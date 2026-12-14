"""
pipeline_kadea_finance.py - Observatoire Credit RDC (Kadea Finance)

Ordre d'execution  :
  1. Collecte (API REST Zenodo 20569260 + API Banque Mondiale COD, triple repli)
  2. Nettoyage & structuration (regles de qualite + quarantaine, sans imputation)
  3. 1er chargement idempotent (donnees propres) + 1er extrait CSV
  4. Regle metier (Scorecard : Approuver / Revoir / Refuser + plafond + 5 cas limites)
  5. Modele predictif (Classification du defaut comparee a la baseline et a la scorecard)
  6. 2e chargement idempotent (decisions + predictions) prouve par COUNT + 2e extrait CSV unifie
  7. Webhook n8n (notification JSON de fin d'execution, non bloquant)


"""
# %% 0. Imports et configuration
import os
import io
import sys
import json
import time
import shutil
import hashlib
import logging
import sqlite3
from datetime import datetime

import numpy as np
import pandas as pd
import requests

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass
try:
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
except NameError:
    pass

DIR_EXTRAIT, DIR_PROCESSED, DIR_LOGS = "data/extrait", "data/processed", "logs"
for _d in (DIR_EXTRAIT, DIR_PROCESSED, DIR_LOGS):
    os.makedirs(_d, exist_ok=True)

DB_PATH = "observatoire.db"
DB_SCHEMA_VERSION = 3

# Fichiers de sortie
CSV_EXTRAIT_PROPRE = os.path.join(DIR_PROCESSED, "extrait_donnees_propres.csv")      # Etape 3
CSV_EXTRAIT_OBSERVATOIRE = os.path.join(DIR_PROCESSED, "extrait_observatoire.csv") # Etape 6
CSV_EXTRAIT_SOURCE = os.path.join(DIR_PROCESSED, "extrait_source.csv")
CSV_METRIQUES = os.path.join(DIR_PROCESSED, "metriques_modele.csv")
CSV_RAPPORT_QUALITE = os.path.join(DIR_LOGS, "rapport_qualite.csv")
LOG_PATH = os.path.join(DIR_LOGS, "collecte.log")
JOURNAL_COLLECTE = os.path.join(DIR_LOGS, "journal_collecte.csv")
META_ZENODO = os.path.join(DIR_EXTRAIT, "meta_zenodo.json")

HORS_LIGNE = os.getenv("OFFLINE", "0") == "1"
SEL_PSEUDO = os.getenv("PSEUDO_SALT", "kadea-finance-dev-only")
ZENODO_RECORD_ID = os.getenv("ZENODO_RECORD_ID", "20569260")
MAX_LIGNES = int(os.getenv("MAX_LIGNES_PAR_SOURCE", "10000"))
ATTRIBUER_PROVINCE = os.getenv("ATTRIBUER_PROVINCE_RDC", "1") == "1"
N8N_WEBHOOK_URL = os.getenv("N8N_WEBHOOK_URL", "").strip()

SEED = 42
TAUX_CHANGE_REPLI = 2300.0

PROVINCES_RDC = [
    "Kinshasa", "Kongo-Central", "Kwango", "Kwilu", "Mai-Ndombe", "Kasaï", "Kasaï-Central",
    "Kasaï-Oriental", "Lomami", "Sankuru", "Maniema", "Sud-Kivu", "Nord-Kivu", "Ituri",
    "Haut-Uele", "Bas-Uele", "Tshopo", "Nord-Ubangi", "Sud-Ubangi", "Mongala", "Équateur",
    "Tshuapa", "Tanganyika", "Haut-Lomami", "Lualaba", "Haut-Katanga",
]

log = logging.getLogger("observatoire_credit_rdc")
log.setLevel(logging.INFO)
log.handlers.clear()
_fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
for _h in (logging.FileHandler(LOG_PATH, encoding="utf-8"), logging.StreamHandler()):
    _h.setFormatter(_fmt)
    log.addHandler(_h)


def journaliser(source, niveau, nb_lignes, erreur=""):
    ligne = pd.DataFrame([{
        "date": datetime.now().isoformat(timespec="seconds"),
        "source": source,
        "niveau": niveau,
        "nb_lignes": nb_lignes,
        "erreur": str(erreur)[:200],
    }])
    ligne.to_csv(JOURNAL_COLLECTE, mode="a", header=not os.path.exists(JOURNAL_COLLECTE), index=False)


# %% 1. COLLECTE : API REST Zenodo & API Banque Mondiale (triple repli)
HEADERS = {"User-Agent": "kadea-observatoire/1.0 (projet pedagogique)"}

ZENODO_REQUIS = {
    "loan_ref", "amount_usd", "term_months", "monthly_income_usd", "defaulted",
    "client_dob", "date_approved", "employment_sector", "months_at_employer",
    "existing_obligations", "product_code",
}
ZENODO_FICHIERS_PREFERES = ["Zimbabwe_Loan_Default_Dataset.csv", "Train.csv"]


def http_get(url, tentatives=3, **kw):
    if HORS_LIGNE:
        raise ConnectionError("Mode hors ligne active (OFFLINE=1)")
    timeout = kw.pop("timeout", 30)
    derniere = None
    for i in range(tentatives):
        try:
            r = requests.get(url, headers=HEADERS, timeout=timeout, **kw)
            r.raise_for_status()
            return r
        except requests.RequestException as e:
            derniere = e
            time.sleep(1.5 * (i + 1))
    raise derniere


def telecharger_zenodo():
    rec = http_get(f"https://zenodo.org/api/records/{ZENODO_RECORD_ID}").json()
    fichiers = rec.get("files", [])
    if isinstance(fichiers, dict):
        entrees = fichiers.get("entries", [])
        fichiers = list(entrees.values()) if isinstance(entrees, dict) else entrees
    par_nom = {f.get("key") or f.get("filename"): f for f in fichiers}
    nom = next((n for n in ZENODO_FICHIERS_PREFERES if n in par_nom), None)
    if nom is None:
        raise ValueError(f"Fichier attendu absent du record Zenodo : {list(par_nom)}")
    f = par_nom[nom]
    url = (f.get("links") or {}).get("self") or f"https://zenodo.org/records/{ZENODO_RECORD_ID}/files/{nom}?download=1"
    contenu = http_get(url).content

    md5_attendu = str(f.get("checksum", "")).replace("md5:", "")
    md5_recu = hashlib.md5(contenu).hexdigest()
    if md5_attendu and md5_recu != md5_attendu:
        raise ValueError(f"md5 different ({md5_recu} != {md5_attendu})")

    df = pd.read_csv(io.BytesIO(contenu))
    manquantes = ZENODO_REQUIS - set(df.columns)
    if manquantes:
        raise ValueError(f"Colonnes Zenodo manquantes : {sorted(manquantes)}")

    with open(META_ZENODO, "w", encoding="utf-8") as fh:
        json.dump({
            "record_id": ZENODO_RECORD_ID,
            "doi": f"10.5281/zenodo.{ZENODO_RECORD_ID}",
            "titre": "Zimbabwe Loan Default Prediction Dataset (synthetique)",
            "fichier": nom,
            "md5": md5_recu,
            "licence": "CC BY 4.0",
            "lignes": len(df),
            "date_telechargement": datetime.now().isoformat(timespec="seconds"),
        }, fh, ensure_ascii=False, indent=2)
    log.info(f"[1. Collecte - Zenodo] {nom} : {len(df)} lignes, md5 verifie")
    return df


INDICATEURS_WB = {
    "taux_change_cdf_usd": "PA.NUS.FCRF",
    "inflation_pct": "FP.CPI.TOTL.ZG",
    "pib_usd": "NY.GDP.MKTP.CD",
}


def telecharger_worldbank():
    series = []
    for nom, code in INDICATEURS_WB.items():
        data = http_get(
            f"https://api.worldbank.org/v2/country/COD/indicator/{code}",
            params={"format": "json", "per_page": 100},
        ).json()
        if not isinstance(data, list) or len(data) < 2 or not data[1]:
            raise ValueError(f"Reponse vide Banque Mondiale pour {code}")
        series.append(pd.Series({int(x["date"]): x["value"] for x in data[1]}, name=nom))
    df = pd.concat(series, axis=1).rename_axis("annee").reset_index().sort_values("annee")
    df = df[df["taux_change_cdf_usd"].notna()].reset_index(drop=True)
    if df.empty:
        raise ValueError("Aucun taux de change CDF/USD disponible")
    return df


def generer_zenodo_synthetique(n=1500, seed=SEED + 1, anomalies=8):
    rng = np.random.default_rng(seed)
    secteurs = [
        "Agriculture", "Mining", "Manufacturing", "Retail_Trade", "Government", "Education",
        "Healthcare", "Construction", "Transport", "Informal_Sector", "NGO", "Finance", "Telecom",
    ]
    produits = ["1", "2", "3", "SME", "PERSONAL", "MICROENTERPRISE"]
    appr = pd.Timestamp("2024-01-01") + pd.to_timedelta(rng.integers(0, 700, n), unit="D")
    dob = pd.Timestamp("1960-01-01") + pd.to_timedelta(rng.integers(0, 16000, n), unit="D")
    revenu = np.clip(rng.lognormal(5.6, 0.7, n), 31, 2800)
    montant = np.clip(revenu * rng.uniform(1, 10, n), 50, 30000)
    duree = rng.integers(1, 49, n)
    anc = rng.integers(1, 241, n).astype(float)
    z = -1.6 + 0.9 * (montant / (revenu * duree.clip(min=3))) * 4 - 0.004 * anc + rng.normal(0, 0.6, n)

    df = pd.DataFrame({
        "loan_ref": [f"SY{i:05d}" for i in range(n)],
        "product_code": rng.choice(produits, n),
        "date_approved": appr.strftime("%Y-%m-%d"),
        "amount_usd": montant.round(2),
        "term_months": duree,
        "client_dob": dob.strftime("%d-%b-%Y"),
        "employment_sector": rng.choice(secteurs, n),
        "months_at_employer": anc,
        "monthly_income_usd": revenu.round(2),
        "existing_obligations": rng.integers(0, 5, n),
        "province": "Harare",
        "defaulted": (rng.random(n) < 1 / (1 + np.exp(-z))).astype(int),
    })
    df.loc[rng.random(n) < 0.08, "monthly_income_usd"] = np.nan
    df.loc[rng.random(n) < 0.05, "months_at_employer"] = np.nan
    for k in rng.integers(0, n, size=min(anomalies, n)):
        df.loc[k, "amount_usd"] = -100
    return pd.concat([df, df.sample(3, random_state=seed)], ignore_index=True)


def collecter_avec_repli(nom, fn_source, fichier_cache, fn_synthetique):
    chemin = os.path.join(DIR_EXTRAIT, fichier_cache)
    try:
        df = fn_source()
        if df is None or df.empty:
            raise ValueError("Resultat vide")
        df.to_csv(chemin, index=False)
        log.info(f"[1. Collecte - {nom}] niveau 1 OK (source_reelle, {len(df)} lignes)")
        journaliser(nom, "source_reelle", len(df))
        return df, "source_reelle"
    except Exception as e:
        log.warning(f"[1. Collecte - {nom}] niveau 1 KO -> cache local ({type(e).__name__}: {e})")
        erreur = e
    try:
        if os.path.exists(chemin):
            df = pd.read_csv(chemin)
            if not df.empty:
                log.info(f"[1. Collecte - {nom}] niveau 2 OK (cache_local, {len(df)} lignes)")
                journaliser(nom, "cache_local", len(df), erreur)
                return df, "cache_local"
    except Exception as e:
        log.warning(f"[1. Collecte - {nom}] niveau 2 KO -> repli synthetique ({e})")
    df = fn_synthetique()
    log.info(f"[1. Collecte - {nom}] niveau 3 OK (synthetique, {len(df)} lignes)")
    journaliser(nom, "synthetique", len(df), erreur)
    return df, "synthetique"


# %% 2. NETTOYAGE & STRUCTURATION (regles de qualite & quarantaine)
VALEURS_VIDES = ["", "NA", "N/A", "na", "n/a", "NaN", "nan", "null", "NULL", "None", "none", "?", "-", "--"]

SEGMENT_PAR_SECTEUR = {
    "Government": "Fonctionnaires",
    "Education": "Fonctionnaires",
    "Healthcare": "Fonctionnaires",
    "Informal_Sector": "Commerçants informels",
    "Retail_Trade": "Commerçants informels",
    "Agriculture": "Commerçants informels",
    "Transport": "Commerçants informels",
    "Mining": "Salariés du secteur privé",
    "Manufacturing": "Salariés du secteur privé",
    "Construction": "Salariés du secteur privé",
    "Finance": "Salariés du secteur privé",
    "Telecom": "Salariés du secteur privé",
    "NGO": "Salariés du secteur privé",
}

COLS_NUM = [
    "age", "anciennete_mois", "duree_mois", "montant_demande_usd",
    "revenu_usd", "historique_incidents", "nb_autres_prets_actifs", "defaut_constate",
]
COLS_SCORE = ["anciennete_mois", "revenu_usd", "historique_incidents", "segment"]


def normaliser_brut(df):
    out = df.copy()
    out.columns = [str(c).strip() for c in out.columns]
    for c in out.select_dtypes(include=["object", "string"]).columns:
        out[c] = out[c].astype("string").str.strip().replace(VALEURS_VIDES, pd.NA)
    return out


def _dates(s):
    try:
        return pd.to_datetime(s, errors="coerce", format="mixed", dayfirst=True)
    except (TypeError, ValueError):
        return pd.to_datetime(s, errors="coerce", dayfirst=True)


def preparer_zenodo(df_src, niveau, taux_change):
    df = normaliser_brut(df_src)
    manquantes = ZENODO_REQUIS - set(df.columns)
    if manquantes:
        raise ValueError(f"Colonnes Zenodo manquantes : {sorted(manquantes)}")

    if len(df) > MAX_LIGNES:
        df = df.sample(MAX_LIGNES, random_state=SEED).sort_index()
    df = df.reset_index(drop=True)

    secteur = df["employment_sector"]
    seg = secteur.map(SEGMENT_PAR_SECTEUR).astype("string")
    prod = df["product_code"].astype("string").str.strip().str.upper()
    est_pme = prod.isin(["1", "1.0", "SME", "PME", "BUSINESS", "MICROENTERPRISE"])
    seg = seg.mask(est_pme, "PME")

    dt_appr = _dates(df["date_approved"])
    dt_dob = _dates(df["client_dob"])
    age = np.floor((dt_appr - dt_dob).dt.days / 365.25)

    out = pd.DataFrame({
        "ref_source": df["loan_ref"].astype("string"),
        "age": age,
        "anciennete_mois": pd.to_numeric(df["months_at_employer"], errors="coerce"),
        "duree_mois": pd.to_numeric(df["term_months"], errors="coerce"),
        "montant_demande_usd": pd.to_numeric(df["amount_usd"], errors="coerce").round(2),
        "revenu_usd": pd.to_numeric(df["monthly_income_usd"], errors="coerce").round(2),
        "historique_incidents": np.nan,  # absent de Zenodo -> reste NULL (zero imputation)
        "nb_autres_prets_actifs": pd.to_numeric(df["existing_obligations"], errors="coerce"),
        "defaut_constate": pd.to_numeric(df["defaulted"], errors="coerce"),
        "segment": seg,
        "date_demande": dt_appr.dt.strftime("%Y-%m-%d").astype("string"),
        "source_donnees": f"zenodo|{niveau}",
        "taux_change_cdf_usd": taux_change,
    })

    num_sig = out[COLS_NUM].astype(float).round(4).apply(
        lambda r: "|".join("nan" if pd.isna(v) else repr(float(v)) for v in r), axis=1
    )
    cle = out["source_donnees"] + "|" + out["ref_source"].fillna("") + "|" + num_sig
    out["id_demande"] = ["REQ-" + hashlib.sha256(c.encode("utf-8")).hexdigest()[:12].upper() for c in cle]
    out["id_client"] = [
        "CLI-" + hashlib.sha256((SEL_PSEUDO + i).encode("utf-8")).hexdigest()[:12].upper()
        for i in out["id_demande"]
    ]

    if ATTRIBUER_PROVINCE:
        out["province"] = [
            PROVINCES_RDC[int(hashlib.sha256(("prov" + i).encode("utf-8")).hexdigest()[:8], 16) % len(PROVINCES_RDC)]
            for i in out["id_demande"]
        ]
        out["origine_province"] = "synthetique(hash)"
    else:
        out["province"] = pd.NA
        out["origine_province"] = "non_attribuee"

    out["champs_non_renseignes"] = out[COLS_SCORE].isna().apply(
        lambda r: ",".join(r.index[r.values]), axis=1
    )
    return out


def _ok_ou_vide(d, col, test):
    return d[col].isna() | test(d[col])


def _date_valide(d):
    dt = pd.to_datetime(d["date_demande"], errors="coerce")
    return d["date_demande"].isna() | (dt.notna() & (dt <= pd.Timestamp.today()) & (dt >= pd.Timestamp("2000-01-01")))


# 1. Règles qualité strictes : zéro valeur vide tolérée dans la base propre
REGLES_QUALITE = {
    "montant_obligatoire_positif":      lambda d: d["montant_demande_usd"] > 0,
    "duree_obligatoire_1_a_120":        lambda d: d["duree_mois"].between(1, 120),
    "age_obligatoire_18_a_90":          lambda d: d["age"].between(18, 90),
    "cible_obligatoire_binaire":        lambda d: d["defaut_constate"].isin([0, 1]),
    "revenu_obligatoire_positif":       lambda d: d["revenu_usd"] > 0,
    "anciennete_obligatoire_0_a_600":   lambda d: d["anciennete_mois"].between(0, 600),
    "secteur_obligatoire":              lambda d: d["segment"].notna(),
    "autres_prets_obligatoire_0_a_50":  lambda d: d["nb_autres_prets_actifs"].between(0, 50),
    "date_obligatoire_valide":          lambda d: pd.to_datetime(d["date_demande"], errors="coerce").between("2000-01-01", pd.Timestamp.today()),
    "pas_de_doublon":                   lambda d: ~d.duplicated(subset=["id_demande"], keep="first"),
}


def appliquer_regles(df, regles):
    echecs = pd.DataFrame({nom: ~f(df).fillna(False).astype(bool) for nom, f in regles.items()}, index=df.index)
    rejet = echecs.any(axis=1)
    motifs = echecs.apply(lambda r: "; ".join(r.index[r.values]), axis=1)
    q = df[rejet].copy()
    q["motif_rejet"] = motifs[rejet]
    return df[~rejet].copy(), q


def rapport_qualite(brut, quarantaine):
    lignes = []
    for src, g in brut.groupby("source_donnees"):
        q = quarantaine[quarantaine["source_donnees"] == src]
        r = {
            "source": src,
            "lignes_brutes": len(g),
            "valides": len(g) - len(q),
            "en_quarantaine": len(q),
        }
        for c in COLS_SCORE:
            r[f"vides_{c}"] = int(g[c].isna().sum())
        motifs = q["motif_rejet"].str.split("; ").explode().value_counts() if len(q) else pd.Series(dtype=int)
        r["motifs_rejet"] = "; ".join(f"{k}={v}" for k, v in motifs.items())
        lignes.append(r)
    rap = pd.DataFrame(lignes)
    rap.to_csv(CSV_RAPPORT_QUALITE, index=False)
    return rap


# %% 3. SQLITE : Schema des 4 tables obligatoires + fonctions idempotentes
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS clients (
    id_client TEXT PRIMARY KEY,
    segment TEXT,
    province TEXT,
    age INTEGER,
    origine_province TEXT
);

CREATE TABLE IF NOT EXISTS demandes_credit (
    id_demande TEXT PRIMARY KEY,
    id_client TEXT NOT NULL REFERENCES clients(id_client),
    date_demande TEXT,
    anciennete_mois REAL,
    revenu_usd REAL,
    montant_demande_usd REAL NOT NULL,
    duree_mois INTEGER,
    historique_incidents INTEGER,
    taux_change_cdf_usd REAL,
    source_donnees TEXT,
    champs_non_renseignes TEXT
);

CREATE TABLE IF NOT EXISTS historique_remboursements (
    id_demande TEXT PRIMARY KEY REFERENCES demandes_credit(id_demande),
    defaut_constate INTEGER NOT NULL,
    nb_autres_prets_actifs INTEGER
);

CREATE TABLE IF NOT EXISTS decisions (
    id_demande TEXT PRIMARY KEY REFERENCES demandes_credit(id_demande),
    score_obtenu INTEGER,
    decision TEXT,
    plafond_accorde_usd REAL,
    classement INTEGER,
    nb_criteres_evalues INTEGER,
    criteres_evalues TEXT,
    version_regle TEXT,
    date_decision TEXT
);

CREATE TABLE IF NOT EXISTS quarantaine (
    cle_ligne TEXT PRIMARY KEY,
    motif_rejet TEXT,
    ligne_json TEXT,
    source TEXT,
    date_rejet TEXT
);
CREATE TABLE IF NOT EXISTS contexte_macro (
    annee INTEGER PRIMARY KEY,
    taux_change_cdf_usd REAL,
    inflation_pct REAL,
    pib_usd REAL,
    source TEXT
);
CREATE TABLE IF NOT EXISTS predictions_defaut (
    id_demande TEXT PRIMARY KEY REFERENCES demandes_credit(id_demande),
    proba_defaut REAL,
    prediction_defaut INTEGER,
    modele TEXT,
    jeu TEXT
);
CREATE TABLE IF NOT EXISTS metriques_modele (
    modele TEXT PRIMARY KEY,
    source_modelisee TEXT,
    auc_roc REAL,
    auc_pr REAL,
    precision_defaut REAL,
    rappel_defaut REAL,
    f1_defaut REAL,
    auc_cv_train REAL,
    n_train INTEGER,
    n_test INTEGER,
    date_run TEXT,
    verdict TEXT
);

CREATE INDEX IF NOT EXISTS idx_clients_province ON clients(province);
CREATE INDEX IF NOT EXISTS idx_demandes_client ON demandes_credit(id_client);
CREATE INDEX IF NOT EXISTS idx_decisions_decision ON decisions(decision);
"""

TABLES = [
    "clients", "demandes_credit", "historique_remboursements", "decisions",
    "quarantaine", "contexte_macro", "predictions_defaut", "metriques_modele",
]


def ouvrir_base():
    if os.path.exists(DB_PATH):
        c = sqlite3.connect(DB_PATH)
        v = c.execute("PRAGMA user_version").fetchone()[0]
        c.close()
        if v != DB_SCHEMA_VERSION:
            archive = f"observatoire_ancien_{datetime.now():%Y%m%d_%H%M%S}.db"
            shutil.move(DB_PATH, archive)
            log.warning(f"[SQLite] ancien schema (v{v}) archive -> {archive}")
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(SCHEMA_SQL)
    conn.execute(f"PRAGMA user_version = {DB_SCHEMA_VERSION}")
    return conn


def upsert(conn, table, df, cle):
    if df is None or df.empty:
        return
    cols = list(df.columns)
    maj = [c for c in cols if c not in cle]
    action = ("UPDATE SET " + ", ".join(f"{c}=excluded.{c}" for c in maj)) if maj else "NOTHING"
    sql = (
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))}) "
        f"ON CONFLICT({', '.join(cle)}) DO {action}"
    )
    lignes = df.astype(object).where(df.notna(), None).values.tolist()
    conn.executemany(sql, lignes)


def compter(conn):
    return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES}


def _entier_nullable(s):
    return pd.to_numeric(s, errors="coerce").round().astype("Int64")


def charger_etape1_donnees_propres(conn, df_clean, df_quarantaine, df_macro, niveau_macro):
    """Etape 3 : Chargement idempotent des tables de base propres + quarantaine + macro."""
    now = datetime.now().isoformat(timespec="seconds")
    with conn:
        cl = df_clean[["id_client", "segment", "province", "age", "origine_province"]].drop_duplicates("id_client").copy()
        cl["age"] = _entier_nullable(cl["age"])
        upsert(conn, "clients", cl, ["id_client"])

        dem = df_clean[[
            "id_demande", "id_client", "date_demande", "anciennete_mois", "revenu_usd",
            "montant_demande_usd", "duree_mois", "historique_incidents", "taux_change_cdf_usd",
            "source_donnees", "champs_non_renseignes",
        ]].copy()
        dem["duree_mois"] = _entier_nullable(dem["duree_mois"])
        dem["historique_incidents"] = _entier_nullable(dem["historique_incidents"])
        upsert(conn, "demandes_credit", dem, ["id_demande"])

        hist = df_clean[["id_demande", "defaut_constate", "nb_autres_prets_actifs"]].copy()
        hist["defaut_constate"] = _entier_nullable(hist["defaut_constate"])
        hist["nb_autres_prets_actifs"] = _entier_nullable(hist["nb_autres_prets_actifs"])
        upsert(conn, "historique_remboursements", hist, ["id_demande"])

        macro = df_macro.copy()
        for c in ("inflation_pct", "pib_usd"):
            if c not in macro.columns:
                macro[c] = np.nan
        macro["annee"] = macro["annee"].astype(int)
        macro["source"] = f"banque_mondiale|{niveau_macro}"
        upsert(conn, "contexte_macro", macro[["annee", "taux_change_cdf_usd", "inflation_pct", "pib_usd", "source"]], ["annee"])

        if df_quarantaine is not None and not df_quarantaine.empty:
            q = df_quarantaine.copy()
            q["cle_ligne"] = q["id_demande"] + "#" + q.groupby("id_demande").cumcount().astype(str)
            q["ligne_json"] = q.drop(columns=["motif_rejet"]).apply(
                lambda r: json.dumps({k: (None if pd.isna(v) else str(v)) for k, v in r.items()}, ensure_ascii=False),
                axis=1,
            )
            q["source"] = q["source_donnees"]
            q["date_rejet"] = now
            upsert(conn, "quarantaine", q[["cle_ligne", "motif_rejet", "ligne_json", "source", "date_rejet"]], ["cle_ligne"])


def exporter_extrait_propre(conn):
    """1er extrait CSV : base propre structuree (avant scoring et prediction)."""
    q = """
    SELECT d.id_demande, d.id_client, d.date_demande, COALESCE(c.segment, 'Non renseigné') AS segment,
           c.province, c.origine_province, c.age, d.montant_demande_usd,
           ROUND(d.montant_demande_usd * d.taux_change_cdf_usd) AS montant_demande_cdf,
           d.revenu_usd, d.anciennete_mois, d.duree_mois, d.historique_incidents,
           h.defaut_constate, h.nb_autres_prets_actifs, d.source_donnees, d.champs_non_renseignes
    FROM demandes_credit d
    JOIN clients c ON c.id_client = d.id_client
    JOIN historique_remboursements h ON h.id_demande = d.id_demande
    ORDER BY d.date_demande DESC, d.id_demande
    """
    df = pd.read_sql_query(q, conn)
    df.to_csv(CSV_EXTRAIT_PROPRE, index=False, encoding="utf-8-sig")
    log.info(f"[3. Export CSV 1] donnees propres exportees : {CSV_EXTRAIT_PROPRE} ({len(df)} lignes)")
    return df


# %% 4. REGLE METIER : Scorecard (Approuver / Revoir / Refuser + plafond)
CONFIG_SCORECARD = {
    "version": "scorecard-v3-zenodo",
    "points_par_critere": 20,
    "anciennete_mois": [(60, 20), (24, 14), (12, 8)],
    "revenu_usd":      [(900, 20), (400, 14), (150, 8)],
    "segment": {
        "Fonctionnaires": 20,
        "Salariés du secteur privé": 14,
        "PME": 10,
        "Commerçants informels": 6,
    },
    "montant_usd":     [(500, 20), (2000, 14), (5000, 8)],
    "incidents": {0: 20, 1: 8},
    "seuil_approuver": 70,
    "seuil_revoir": 50,
    "incidents_bloquant_approbation": 2,
    "min_criteres": 3,
    "coef_decision": {"Approuver": 1.0, "Revoir": 0.5, "Refuser": 0.0},
    "taux_effort_max": 0.35,
}
CRITERES = ["anciennete", "revenu", "historique", "secteur", "montant"]


def _vide(v):
    return v is None or bool(pd.isna(v))


def _palier_min(valeur, paliers):
    for seuil, pts in paliers:
        if valeur >= seuil:
            return pts
    return 0


def _palier_max(valeur, paliers):
    for seuil, pts in paliers:
        if valeur <= seuil:
            return pts
    return 0


def evaluer_criteres(d, cfg=CONFIG_SCORECARD):
    pts = {c: None for c in CRITERES}
    if not _vide(d.get("anciennete_mois")):
        pts["anciennete"] = _palier_min(d["anciennete_mois"], cfg["anciennete_mois"])
    if not _vide(d.get("revenu_usd")):
        pts["revenu"] = _palier_min(d["revenu_usd"], cfg["revenu_usd"])
    if not _vide(d.get("historique_incidents")):
        pts["historique"] = cfg["incidents"].get(int(d["historique_incidents"]), 0)
    if not _vide(d.get("segment")) and d["segment"] in cfg["segment"]:
        pts["secteur"] = cfg["segment"][d["segment"]]
    if not _vide(d.get("montant_demande_usd")):
        pts["montant"] = _palier_max(d["montant_demande_usd"], cfg["montant_usd"])
    return pts


def scorer_dossier(d, cfg=CONFIG_SCORECARD):
    pts = evaluer_criteres(d, cfg)
    evalues = {k: v for k, v in pts.items() if v is not None}
    n = len(evalues)
    score = int(round(100 * sum(evalues.values()) / (cfg["points_par_critere"] * n))) if n else 0

    if score >= cfg["seuil_approuver"]:
        decision = "Approuver"
    elif score >= cfg["seuil_revoir"]:
        decision = "Revoir"
    else:
        decision = "Refuser"

    inc = d.get("historique_incidents")
    if decision == "Approuver" and not _vide(inc) and int(inc) >= cfg["incidents_bloquant_approbation"]:
        decision = "Revoir"
    if n < cfg["min_criteres"] and decision != "Refuser":
        decision = "Revoir"

    plafond = float(d["montant_demande_usd"]) * cfg["coef_decision"][decision]
    if not _vide(d.get("revenu_usd")) and not _vide(d.get("duree_mois")):
        plafond = min(plafond, cfg["taux_effort_max"] * float(d["revenu_usd"]) * float(d["duree_mois"]))
    return score, decision, round(plafond, 2), n, ",".join(evalues)


def appliquer_scorecard(df, cfg=CONFIG_SCORECARD):
    out = df.copy()
    res = [scorer_dossier(r, cfg) for r in out.to_dict("records")]
    out["score_obtenu"] = [r[0] for r in res]
    out["decision"] = [r[1] for r in res]
    out["plafond_accorde_usd"] = [r[2] for r in res]
    out["nb_criteres_evalues"] = [r[3] for r in res]
    out["criteres_evalues"] = [r[4] for r in res]
    ordre = out.sort_values(
        ["score_obtenu", "montant_demande_usd", "id_demande"],
        ascending=[False, True, True],
    ).index
    out.loc[ordre, "classement"] = range(1, len(out) + 1)
    out["classement"] = out["classement"].astype(int)
    return out


def tester_regle(cfg=CONFIG_SCORECARD):
    nan = float("nan")
    c1 = {"anciennete_mois": 24, "revenu_usd": 400, "segment": "Fonctionnaires",
          "montant_demande_usd": 5000.0, "duree_mois": 60, "historique_incidents": nan}
    assert scorer_dossier(c1, cfg)[:4] == (70, "Approuver", 5000.0, 4)

    c2 = {"anciennete_mois": 60, "revenu_usd": 200, "segment": "Fonctionnaires",
          "montant_demande_usd": 3000.0, "duree_mois": 12, "historique_incidents": nan}
    assert scorer_dossier(c2, cfg)[:4] == (70, "Approuver", 840.0, 4)

    c3 = {"anciennete_mois": nan, "revenu_usd": nan, "segment": "Fonctionnaires",
          "montant_demande_usd": 400.0, "duree_mois": 12, "historique_incidents": nan}
    assert scorer_dossier(c3, cfg)[:4] == (100, "Revoir", 200.0, 2)

    c4 = {"anciennete_mois": 12, "revenu_usd": 400, "segment": "PME",
          "montant_demande_usd": 3000.0, "duree_mois": 24, "historique_incidents": nan}
    assert scorer_dossier(c4, cfg)[:4] == (50, "Revoir", 1500.0, 4)

    c5 = {"anciennete_mois": 0, "revenu_usd": 50, "segment": "Commerçants informels",
          "montant_demande_usd": 20000.0, "duree_mois": 48, "historique_incidents": nan}
    assert scorer_dossier(c5, cfg)[:4] == (8, "Refuser", 0.0, 4)
    return True


# %% 5. MODELE PREDICTIF : Classification du defaut 
FEATURES_ZENODO = [
    "age", "anciennete_mois", "duree_mois", "montant_log", "revenu_log", "nb_autres_prets_actifs"
]


def entrainer_et_comparer(df):
    try:
        from sklearn.model_selection import train_test_split, StratifiedKFold, cross_val_score
        from sklearn.linear_model import LogisticRegression
        from sklearn.ensemble import RandomForestClassifier
        from sklearn.dummy import DummyClassifier
        from sklearn.pipeline import make_pipeline
        from sklearn.preprocessing import StandardScaler
        from sklearn.metrics import roc_auc_score, average_precision_score, precision_score, recall_score, f1_score
    except ImportError:
        log.warning("[5. Modele] scikit-learn absent : etape bonus ignoree")
        return None, None

    d = df.copy()
    d["montant_log"] = np.log1p(d["montant_demande_usd"])
    d["revenu_log"] = np.log1p(d["revenu_usd"])
    complet = d.dropna(subset=FEATURES_ZENODO)

    if len(complet) < 500 or complet["defaut_constate"].value_counts().min() < 30:
        log.warning("[5. Modele] trop peu de lignes completes : etape ignoree")
        return None, None

    src = complet["source_donnees"].iloc[0]
    y = complet["defaut_constate"].astype(int)
    idx_tr, idx_te = train_test_split(complet.index, test_size=0.25, stratify=y, random_state=SEED)
    X_tr, X_te = complet.loc[idx_tr, FEATURES_ZENODO], complet.loc[idx_te, FEATURES_ZENODO]
    y_tr, y_te = y[idx_tr], y[idx_te]

    modeles = {
        "baseline_prior": DummyClassifier(strategy="prior"),
        "regression_logistique": make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000, class_weight="balanced")),
        "foret_aleatoire": RandomForestClassifier(
            n_estimators=200, min_samples_leaf=5, max_depth=8,
            class_weight="balanced_subsample", random_state=SEED, n_jobs=-1
        ),
    }
    cv = StratifiedKFold(5, shuffle=True, random_state=SEED)

    def metr(nom, proba, auc_cv=np.nan):
        pred = (proba >= 0.5).astype(int)
        return {
            "modele": nom,
            "source_modelisee": src,
            "auc_roc": roc_auc_score(y_te, proba),
            "auc_pr": average_precision_score(y_te, proba),
            "precision_defaut": precision_score(y_te, pred, zero_division=0),
            "rappel_defaut": recall_score(y_te, pred, zero_division=0),
            "f1_defaut": f1_score(y_te, pred, zero_division=0),
            "auc_cv_train": auc_cv,
            "n_train": len(y_tr),
            "n_test": len(y_te),
            "date_run": datetime.now().isoformat(timespec="seconds"),
        }

    lignes = []
    for nom, m in modeles.items():
        auc_cv = np.nan if nom == "baseline_prior" else cross_val_score(m, X_tr, y_tr, cv=cv, scoring="roc_auc").mean()
        m.fit(X_tr, y_tr)
        lignes.append(metr(nom, m.predict_proba(X_te)[:, 1], auc_cv))
    lignes.append(metr("scorecard_regle_metier", ((100 - complet.loc[idx_te, "score_obtenu"]) / 100).values))
    met = pd.DataFrame(lignes)

    ml = met[met["modele"].isin(["regression_logistique", "foret_aleatoire"])]
    meilleur = ml.sort_values("auc_roc", ascending=False).iloc[0]
    auc_base = float(met.loc[met["modele"] == "baseline_prior", "auc_roc"].iloc[0])
    auc_sc = float(met.loc[met["modele"] == "scorecard_regle_metier", "auc_roc"].iloc[0])

    if meilleur["auc_roc"] - auc_base < 0.02:
        verdict = "NE BAT PAS la baseline : conclusion valable, a documenter honnetement."
    elif meilleur["auc_roc"] - auc_sc < 0.02:
        verdict = "bat la baseline mais n'apporte rien de significatif par rapport a la scorecard."
    else:
        verdict = "bat la baseline ET la scorecard : le modele apporte un signal en plus."
    log.info(f"[5. Modele] meilleur = {meilleur['modele']} (AUC {meilleur['auc_roc']:.3f}) -> {verdict}")

    proba_all = modeles[meilleur["modele"]].predict_proba(complet[FEATURES_ZENODO])[:, 1]
    preds = pd.DataFrame({
        "id_demande": complet["id_demande"].values,
        "proba_defaut": proba_all.round(4),
        "prediction_defaut": (proba_all >= 0.5).astype(int),
        "modele": meilleur["modele"],
        "jeu": np.where(complet.index.isin(idx_te), "test", "train"),
    })
    met["verdict"] = verdict
    return met, preds


# %% 6. 2e CHARGEMENT IDEMPOTENT (Decisions & Predictions) + 2e EXTRAIT CSV UNIFIE
def charger_etape2_decisions_et_predictions(conn, df_score, df_pred, df_met):
    """Etape 6 : Chargement idempotent des decisions de la scorecard et des predictions."""
    now = datetime.now().isoformat(timespec="seconds")
    with conn:
        dec = df_score[[
            "id_demande", "score_obtenu", "decision", "plafond_accorde_usd", "classement",
            "nb_criteres_evalues", "criteres_evalues",
        ]].copy()
        dec["version_regle"] = CONFIG_SCORECARD["version"]
        dec["date_decision"] = now
        upsert(conn, "decisions", dec, ["id_demande"])

        upsert(conn, "predictions_defaut", df_pred, ["id_demande"])
        upsert(conn, "metriques_modele", df_met, ["modele"])


def exporter_extrait_final_unifie(conn):

    """Extrait CSV 100 % complet (zéro case vide / zéro NULL)."""
    q = """
    SELECT d.id_demande, d.id_client, d.date_demande, c.segment,
           c.province, c.origine_province, c.age, d.montant_demande_usd,
           ROUND(d.montant_demande_usd * d.taux_change_cdf_usd) AS montant_demande_cdf,
           d.revenu_usd, d.anciennete_mois, d.duree_mois, d.source_donnees,
           h.defaut_constate, h.nb_autres_prets_actifs,
           dec.score_obtenu, dec.decision, dec.plafond_accorde_usd, dec.classement,
           dec.nb_criteres_evalues, dec.criteres_evalues, dec.version_regle,
           p.proba_defaut, p.prediction_defaut, p.modele AS modele_prediction, p.jeu AS jeu_modele
    FROM demandes_credit d
    JOIN clients c ON c.id_client = d.id_client
    JOIN historique_remboursements h ON h.id_demande = d.id_demande
    JOIN decisions dec ON dec.id_demande = d.id_demande
    LEFT JOIN predictions_defaut p ON p.id_demande = d.id_demande
    ORDER BY dec.classement
    """
    df = pd.read_sql_query(q, conn)
    assert df.isna().sum().sum() == 0, f"Valeurs vides detectees : {df.isna().sum()[df.isna().sum() > 0].to_dict()}"
    df.to_csv(CSV_EXTRAIT_OBSERVATOIRE, index=False, encoding="utf-8-sig")
    log.info(f"[6. Export CSV 2] base unifiee 100 % complete : {CSV_EXTRAIT_OBSERVATOIRE} ({len(df)} lignes)")
    return df


def requetes_controle(conn):
    q1 = """
    SELECT COALESCE(c.province, 'Non attribuée') AS province,
           COUNT(*) AS nb_demandes,
           ROUND(AVG(dec.score_obtenu), 1) AS score_moyen,
           ROUND(100.0 * AVG(dec.decision = 'Approuver'), 1) AS taux_approbation_pct
    FROM decisions dec
    JOIN demandes_credit d ON d.id_demande = dec.id_demande
    JOIN clients c ON c.id_client = d.id_client
    GROUP BY 1
    ORDER BY score_moyen DESC
    LIMIT 10
    """
    q2 = """
    SELECT COALESCE(c.segment, 'Non renseigné') AS segment,
           dec.decision,
           COUNT(*) AS nb_dossiers,
           ROUND(100.0 * AVG(h.defaut_constate), 1) AS taux_defaut_pct,
           ROUND(SUM(dec.plafond_accorde_usd), 2) AS plafond_total_usd
    FROM decisions dec
    JOIN demandes_credit d ON d.id_demande = dec.id_demande
    JOIN clients c ON c.id_client = d.id_client
    JOIN historique_remboursements h ON h.id_demande = d.id_demande
    GROUP BY 1, 2
    ORDER BY 1, 2
    """
    print("\n--- GROUP BY province RDC (top 10 par score moyen) ---")
    print(pd.read_sql_query(q1, conn).to_string(index=False))
    print("\n--- JOIN segment x decision (donnees Zenodo : non representatives de la RDC) ---")
    print(pd.read_sql_query(q2, conn).to_string(index=False))


# %% 7. WEBHOOK N8N (Notification JSON non bloquante)
def notifier_webhook_n8n(payload):
    """Envoie les KPI et le resume d'execution au webhook n8n si N8N_WEBHOOK_URL est defini."""
    if not N8N_WEBHOOK_URL:
        log.info("[7. Webhook n8n] N8N_WEBHOOK_URL non configure (notification ignoree)")
        return False
    if HORS_LIGNE:
        log.warning("[7. Webhook n8n] Mode hors ligne (OFFLINE=1) : notification differee")
        return False
    try:
        r = requests.post(
            N8N_WEBHOOK_URL,
            json=payload,
            headers={"Content-Type": "application/json", "User-Agent": "kadea-observatoire/1.0"},
            timeout=15,
        )
        r.raise_for_status()
        log.info(f"[7. Webhook n8n] Notification envoyee avec succes (HTTP {r.status_code})")
        return True
    except Exception as e:
        log.warning(f"[7. Webhook n8n] Echec non bloquant de l'envoi : {type(e).__name__}: {e}")
        return False


# %% 8. ORCHESTRATION DE BOUT EN BOUT
def main():
    log.info("=== DEMARRAGE PIPELINE KADEA FINANCE ===")

    # --- ETAPE 1 : COLLECTE ---
    df_zenodo_raw, niveau_zenodo = collecter_avec_repli(
        "Zenodo Zimbabwe", telecharger_zenodo, "zenodo_extrait.csv",
        lambda: generer_zenodo_synthetique(1500, SEED + 1, 8),
    )
    df_macro, niveau_macro = collecter_avec_repli(
        "Banque Mondiale COD", telecharger_worldbank, "worldbank_rdc_extrait.csv",
        lambda: pd.DataFrame({"annee": [2024], "taux_change_cdf_usd": [TAUX_CHANGE_REPLI]}),
    )
    taux_change = float(df_macro.sort_values("annee")["taux_change_cdf_usd"].dropna().iloc[-1])

    # --- ETAPE 2 : NETTOYAGE & STRUCTURATION (QUALITE & QUARANTAINE) ---
    brut = preparer_zenodo(df_zenodo_raw, niveau_zenodo, taux_change)
    brut.to_csv(CSV_EXTRAIT_SOURCE, index=False, encoding="utf-8-sig")
    df_clean, df_quarantaine = appliquer_regles(brut, REGLES_QUALITE)
    rap = rapport_qualite(brut, df_quarantaine)
    log.info(f"[2. Nettoyage] valides : {len(df_clean)} | quarantaine : {len(df_quarantaine)}")
    print("\n=== RAPPORT QUALITE ===")
    print(rap.to_string(index=False))

    if df_clean.empty:
        raise RuntimeError("Aucune ligne valide apres controle qualite")
    df_clean = df_clean.reset_index(drop=True)

    # --- ETAPE 3 : 1er CHARGEMENT IDEMPOTENT (DONNEES PROPRES) + 1er EXTRAIT CSV ---
    conn = ouvrir_base()
    charger_etape1_donnees_propres(conn, df_clean, df_quarantaine, df_macro, niveau_macro)
    c1_avant = compter(conn)
    charger_etape1_donnees_propres(conn, df_clean, df_quarantaine, df_macro, niveau_macro)
    c1_apres = compter(conn)
    assert c1_avant == c1_apres, f"IDEMPOTENCE ETAPE 3 VIOLEE : {c1_avant} != {c1_apres}"
    log.info("[3. Chargement 1] donnees propres chargees sans doublon")
    exporter_extrait_propre(conn)

    # --- ETAPE 4 : REGLE METIER (SCORECARD) ---
    tester_regle()
    log.info("[4. Regle metier] 5 cas limites OK")
    df_score = appliquer_scorecard(df_clean)
    log.info("[4. Regle metier] decisions :\n" + df_score["decision"].value_counts().to_string())

    # --- ETAPE 5 : MODELE PREDICTIF (CLASSIFICATION) ---
    df_met, df_pred = entrainer_et_comparer(df_score)
    if df_met is not None:
        df_met.to_csv(CSV_METRIQUES, index=False)

    # --- ETAPE 6 : 2e CHARGEMENT IDEMPOTENT (DECISIONS + PREDICTIONS) + 2e EXTRAIT CSV ---
    charger_etape2_decisions_et_predictions(conn, df_score, df_pred, df_met)
    c2_avant = compter(conn)
    charger_etape2_decisions_et_predictions(conn, df_score, df_pred, df_met)
    c2_apres = compter(conn)
    assert c2_avant == c2_apres, f"IDEMPOTENCE ETAPE 6 VIOLEE : {c2_avant} != {c2_apres}"
    log.info("[6. Chargement 2] decisions & predictions chargees sans doublon")

    print("\n=== PREUVE D'IDEMPOTENCE FINALE (COUNT avant / apres rejeu) ===")
    for t in TABLES:
        print(f" - {t:<28} {c2_avant[t]:>7} / {c2_apres[t]:>7}")

    violations = conn.execute("PRAGMA foreign_key_check").fetchall()
    assert not violations, f"Cles etrangeres violees : {violations[:3]}"

    df_final = exporter_extrait_final_unifie(conn)
    requetes_controle(conn)
    conn.close()

    # --- ETAPE 7 : WEBHOOK N8N (NOTIFICATION) ---
    taux_defaut = round(100.0 * float(df_final["defaut_constate"].mean()), 2)
    taux_approb = round(100.0 * float((df_final["decision"] == "Approuver").mean()), 2)
    score_moyen = round(float(df_final["score_obtenu"].mean()), 1)
    payload_n8n = {
        "evenement": "pipeline_kadea_finance_termine",
        "date_execution": datetime.now().isoformat(timespec="seconds"),
        "source_zenodo": niveau_zenodo,
        "source_macro": niveau_macro,
        "taux_change_cdf_usd": taux_change,
        "volumes": {
            "dossiers_valides": int(len(df_final)),
            "dossiers_quarantaine": int(len(df_quarantaine)),
            "approuves": int((df_final["decision"] == "Approuver").sum()),
            "a_revoir": int((df_final["decision"] == "Revoir").sum()),
            "refuses": int((df_final["decision"] == "Refuser").sum()),
        },
        "kpi": {
            "taux_defaut_pct": taux_defaut,
            "taux_approbation_pct": taux_approb,
            "score_moyen": score_moyen,
            "plafond_total_accorde_usd": round(float(df_final["plafond_accorde_usd"].sum()), 2),
        },
        "avertissement": "Donnees Zenodo synthetiques/etrangeres — non representatives des emprunteurs de la RDC.",
    }
    notifier_webhook_n8n(payload_n8n)
    log.info("=== PIPELINE TERMINE AVEC SUCCES ===")


if __name__ == "__main__":
    main()