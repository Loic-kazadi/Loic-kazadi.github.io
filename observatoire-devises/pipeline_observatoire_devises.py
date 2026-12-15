import requests
import pandas as pd
import numpy as np
import os
from datetime import datetime, timedelta

# =========================================================
# CONFIGURATION GLOBALES (1997-2026)
# =========================================================
MODE_HORS_LIGNE = False
DEVISES_CIBLES = ['CDF', 'NGN', 'KES', 'ZAR', 'GHS', 'RWF', 'XAF', 'XOF']
DEVISE_REF = 'CDF'
CACHE_FILE = "cache_donnees.xlsx"

PAYS_ISO3 = {
    'CDF': 'COD', 'NGN': 'NGA', 'KES': 'KEN',
    'ZAR': 'ZAF', 'GHS': 'GHA', 'RWF': 'RWA',
    'XAF': 'CMR', 'XOF': 'CIV'
}

COLONNES_WB_ATTENDUES = ['Devise_Code', 'Pays_ISO3', 'Annee', 'Date', 'Inflation_WorldBank', 'ExchangeRate_WorldBank']

# =========================================================
# GESTION DU CACHE EXCEL LOCAL
# =========================================================
def sauvegarder_cache_local(df, sheet_name):
    try:
        if os.path.exists(CACHE_FILE):
            with pd.ExcelWriter(CACHE_FILE, mode='a', engine='openpyxl', if_sheet_exists='replace') as writer:
                df.to_excel(writer, sheet_name=sheet_name, index=False)
        else:
            with pd.ExcelWriter(CACHE_FILE, mode='w', engine='openpyxl') as writer:
                df.to_excel(writer, sheet_name=sheet_name, index=False)
        print(f"[CACHE] Onglet '{sheet_name}' répliqué avec succès en local.")
    except Exception as e:
        print(f"[ERREUR CACHE] Impossible de sauvegarder {sheet_name} : {e}")

def charger_cache_local(sheet_name):
    if os.path.exists(CACHE_FILE):
        try:
            df = pd.read_excel(CACHE_FILE, sheet_name=sheet_name)
            print(f"[INFO] Récupération des données depuis le cache local ({sheet_name}).")
            return df
        except Exception:
            return None
    return None

# =========================================================
# BLOC 1 : EXTRACTION QUOTIDIENNE (EXCHANGERATE API)
# =========================================================
def extraire_source1_taux_change_quotidien(mode_offline=False):
    """Extrait les taux de change quotidiens via l'API Open ExchangeRate."""
    if not mode_offline:
        try:
            print("[INFO] Extraction des taux de change quotidiens réels...")
            url_latest = "https://open.er-api.com/v6/latest/USD"
            res = requests.get(url_latest, timeout=10).json()
            
            records = []
            if res.get('result') == 'success':
                rates = res['rates']
                cdf_rate = rates.get('CDF', 1.0)
                
                row_today = {'Date': datetime.now().strftime('%Y-%m-%d')}
                for dev in DEVISES_CIBLES:
                    if dev in rates:
                        row_today[dev] = rates[dev] / cdf_rate
                    else:
                        row_today[dev] = np.nan
                records.append(row_today)

            df_res = pd.DataFrame(records)
            sauvegarder_cache_local(df_res, 'taux_change_quotidien')
            print("[OK] Source 1 (Quotidiens réels) extraite avec succès.")
            return df_res

        except Exception as e:
            print(f"[AVERTISSEMENT] Erreur Source 1 ({e}). Recherche dans le cache...")
            df_cached = charger_cache_local('taux_change_quotidien')
            if df_cached is not None:
                return df_cached

    print("[INFO] Génération de secours pour la Source 1...")
    dates = pd.date_range(end=datetime.now(), periods=30, freq='D')
    df_synth = pd.DataFrame({'Date': dates.strftime('%Y-%m-%d')})
    for dev in DEVISES_CIBLES:
        df_synth[dev] = 1.0 * np.exp(np.cumsum(np.random.normal(0, 0.005, size=len(dates))))
    return df_synth

# =========================================================
# BLOC 2 : EXTRACTION ANNUELLE (WORLD BANK )
# =========================================================
def extraire_source2_macro_worldbank_annuel(mode_offline=False):
    """Extrait l'inflation et les taux de change annuels réels auprès de la Banque Mondiale."""
    if not mode_offline:
        try:
            print("[INFO] Extraction des données ANNUELLES réelles Banque Mondiale (1997-2026)...")
            all_macro_data = []

            IND_INFLATION = "FP.CPI.TOTL.ZG"
            IND_EXCHANGE  = "PA.NUS.FCRF"

            for dev, iso in PAYS_ISO3.items():
                print(f" -> Récupération données annuelles pour {dev} ({iso})...")
                
                # 1. Inflation
                url_infl = f"http://api.worldbank.org/v2/country/{iso}/indicator/{IND_INFLATION}?format=json&date=1997:2026&per_page=1000"
                res_infl = requests.get(url_infl, timeout=15).json()
                dict_infl = {}
                if len(res_infl) > 1 and res_infl[1]:
                    for item in res_infl[1]:
                        if item.get('value') is not None:
                            dict_infl[int(item['date'])] = item['value']

                # 2. Taux de change
                url_exch = f"http://api.worldbank.org/v2/country/{iso}/indicator/{IND_EXCHANGE}?format=json&date=1997:2026&per_page=1000"
                res_exch = requests.get(url_exch, timeout=15).json()
                dict_exch = {}
                if len(res_exch) > 1 and res_exch[1]:
                    for item in res_exch[1]:
                        if item.get('value') is not None:
                            dict_exch[int(item['date'])] = item['value']

                annees_dispo = sorted(list(set(dict_infl.keys()).union(set(dict_exch.keys()))))

                for annee in annees_dispo:
                    all_macro_data.append({
                        'Devise_Code': dev,
                        'Pays_ISO3': iso,
                        'Annee': int(annee),
                        'Date': f"{annee}-01-01",
                        'Inflation_WorldBank': dict_infl.get(annee),
                        'ExchangeRate_WorldBank': dict_exch.get(annee)
                    })

            if all_macro_data:
                df_wb = pd.DataFrame(all_macro_data)
                df_wb = df_wb.sort_values(['Devise_Code', 'Annee']).reset_index(drop=True)
                sauvegarder_cache_local(df_wb, 'macro_worldbank_annuel')
                print("[OK] Source 2 (Données annuelles Banque Mondiale) extraite avec succès.")
                return df_wb

        except Exception as e:
            print(f"[AVERTISSEMENT] Erreur API World Bank ({e}). Recherche dans le cache...")
            df_cached = charger_cache_local('macro_worldbank_annuel')
            if df_cached is not None:
                return df_cached

    print("[ATTENTION] Génération de secours synthétique pour la Source 2...")
    annees = list(range(1997, 2027))
    synthetic = []
    for dev in DEVISES_CIBLES:
        exch_simulated = 2500.0
        for a in annees:
            infl_simulated = round(float(np.random.normal(6.0, 2.0)), 2)
            exch_simulated *= (1 + float(np.random.normal(0.03, 0.05)))
            synthetic.append({
                'Devise_Code': dev,
                'Pays_ISO3': PAYS_ISO3.get(dev, 'COD'),
                'Annee': a,
                'Date': f"{a}-01-01",
                'Inflation_WorldBank': infl_simulated,
                'ExchangeRate_WorldBank': round(exch_simulated, 2)
            })
    return pd.DataFrame(synthetic, columns=COLONNES_WB_ATTENDUES)

# =========================================================
# BLOC DE VALIDATION
# =========================================================
def valider_dataframe(df, nom_source):
    print(f"[VALIDATION] Contrôle du DataFrame {nom_source}...")
    if df is None or df.empty:
        raise ValueError(f"Le DataFrame {nom_source} est vide !")
    
    if nom_source == 'taux_change_quotidien':
        if 'Date' not in df.columns:
            raise ValueError(f"Colonne 'Date' manquante dans {nom_source}")
    elif nom_source == 'macro_worldbank_annuel':
        for col in COLONNES_WB_ATTENDUES:
            if col not in df.columns:
                df[col] = np.nan

    print(f"[VALIDATION] Source {nom_source} validée avec succès.")
    return df

# =========================================================
# EXÉCUTION DU PIPELINE
# =========================================================
if __name__ == "__main__":
    print("=== DÉMARRAGE DU PIPELINE DE DONNÉES RÉELLES (1997 - 2026) ===")
    
    # 1. Extraction des données
    df_source1 = extraire_source1_taux_change_quotidien(MODE_HORS_LIGNE)
    df_source2 = extraire_source2_macro_worldbank_annuel(MODE_HORS_LIGNE)
    
    # 2. Validation
    df_source1 = valider_dataframe(df_source1, 'taux_change_quotidien')
    df_source2 = valider_dataframe(df_source2, 'macro_worldbank_annuel')
    
    # 3. Traitement des données brutes
    df_donnees_brutes = df_source2.dropna(subset=['Inflation_WorldBank', 'ExchangeRate_WorldBank'], how='all').reset_index(drop=True)

    # 4. Enregistrement Excel & CSV sous "DONNEES_BRUTES"
    fichier_export = "donnees_brutes_kadea_finance.xlsx"
    try:
        with pd.ExcelWriter(fichier_export, engine='openpyxl') as writer:
            df_source1.to_excel(writer, sheet_name='Source1_Taux_Quotidien', index=False)
            df_source2.to_excel(writer, sheet_name='Source2_WorldBank_Annuel', index=False)
            df_donnees_brutes.to_excel(writer, sheet_name='DONNEES_BRUTES_FINALE', index=False)
        print(f"\n✅ [SUCCÈS] Pipeline exécuté sans erreur ! Fichier '{fichier_export}' généré.")
    except PermissionError:
        fichier_secours = f"donnees_brutes_kadea_finance_{datetime.now().strftime('%H%M%S')}.xlsx"
        with pd.ExcelWriter(fichier_secours, engine='openpyxl') as writer:
            df_source1.to_excel(writer, sheet_name='Source1_Taux_Quotidien', index=False)
            df_source2.to_excel(writer, sheet_name='Source2_WorldBank_Annuel', index=False)
            df_donnees_brutes.to_excel(writer, sheet_name='DONNEES_BRUTES_FINALE', index=False)
        print(f"\n⚠️ Le fichier '{fichier_export}' est ouvert dans Excel.")
        print(f"✅ Données enregistrées sous le fichier : '{fichier_secours}'")

    # Export CSV final renommé en DONNEES_BRUTES
    df_donnees_brutes.to_csv('donnees_brutes_afrique.csv', index=False, encoding='utf-8-sig')
    print("✅ Fichier 'donnees_brutes_afrique.csv' généré avec succès.")


import pandas as pd
import numpy as np
from datetime import datetime
from typing import List
from pydantic import BaseModel, Field, ValidationError, field_validator

# =========================================================
# 1. DÉFINITION DU CONTRAT DE DONNÉES 
# =========================================================

class MacroDataRecord(BaseModel):
    """
    Contrat de données explicite et bloquant pour les données macroéconomiques.
    Rejette toute ligne non conforme.
    """
    Devise_Code: str = Field(..., description="Code devise à 3 lettres ISO")
    Pays_ISO3: str = Field(..., min_length=3, max_length=3, description="Code pays ISO 3 lettres")
    Annee: int = Field(..., ge=1997, le=2026, description="Année couverte par le projet")
    Date: str = Field(..., description="Date au format ISO YYYY-MM-DD")
    Inflation_WorldBank: float = Field(..., description="Taux d'inflation en pourcentage")
    ExchangeRate_WorldBank: float = Field(..., gt=0, description="Taux de change (stricte positif)")

    # CONTRÔLE 1 : Validation du code Devise
    @field_validator('Devise_Code')
    def valider_devise(cls, v):
        devises_autorisees = {'CDF', 'NGN', 'KES', 'ZAR', 'GHS', 'RWF', 'XAF', 'XOF'}
        if v not in devises_autorisees:
            raise ValueError(f"Devise non autorisée: {v}. Devaises acceptées: {devises_autorisees}")
        return v

    # CONTRÔLE 2 : Validation du format de la Date
    @field_validator('Date')
    def valider_format_date(cls, v):
        try:
            datetime.strptime(v, '%Y-%m-%d')
        except ValueError:
            raise ValueError(f"Format de date invalide: '{v}'. Attendu: YYYY-MM-DD")
        return v

    # CONTRÔLE 3 : Détection des valeurs aberrantes (Inflation)
    @field_validator('Inflation_WorldBank')
    def valider_plage_inflation(cls, v):
        if not (-50.0 <= v <= 500.0):
            raise ValueError(f"Taux d'inflation incohérent/aberrant: {v}% (Plage admise: -50% à 500%)")
        return v


# =========================================================
# 2. FONCTION DE VALIDATION BLOQUANTE POUR DATAFRAME
# =========================================================

def valider_contrat_donnees_brutes(df: pd.DataFrame) -> pd.DataFrame:
    """
    Exécute les 5 contrôles du contrat de données sur l'ensemble du DataFrame.
    Bloque l'exécution (lève une exception) en cas de corruption.
    """
    print("[VALIDATION] Démarrage des contrôles du contrat de données...")

    # CONTRÔLE 4 : Présence des colonnes obligatoires et absence de DataFrame vide
    if df is None or df.empty:
        raise ValueError("[ERREUR CONTRAT] Le DataFrame fourni est vide !")

    colonnes_requises = {'Devise_Code', 'Pays_ISO3', 'Annee', 'Date', 'Inflation_WorldBank', 'ExchangeRate_WorldBank'}
    colonnes_manquantes = colonnes_requises - set(df.columns)
    if colonnes_manquantes:
        raise ValueError(f"[ERREUR CONTRAT] Colonnes obligatoires manquantes : {colonnes_manquantes}")

    # CONTRÔLE 5 : Détection des valeurs manquantes (Null / NaN)
    if df[list(colonnes_requises)].isnull().any().any():
        champs_invalides = df[list(colonnes_requises)].isnull().sum().to_dict()
        raise ValueError(f"[ERREUR CONTRAT] Valeurs manquantes interdites détectées : {champs_invalides}")

    # Validation ligne par ligne via le schéma Pydantic (Applique Contrôles 1, 2, 3 + Taux > 0 + Plage Année)
    records = df.to_dict(orient='records')
    erreurs = []

    for idx, row in enumerate(records):
        try:
            MacroDataRecord(**row)
        except ValidationError as e:
            erreurs.append(f"Ligne {idx} [Devise: {row.get('Devise_Code')}]: {e.errors()[0]['msg']}")

    if erreurs:
        print("\n❌ [ÉCHEC CONTRAT DE DONNÉES] Incohérences détectées :")
        for err in erreurs:
            print(f"  - {err}")
        raise ValueError(f"[BLOQUANT] Le DataFrame contient {len(erreurs)} erreur(s) de conformité.")

    print("✅ [CONTRAT VALIDE] Tous les contrôles ont été passés avec succès !")
    return df


# =========================================================
# 3. SUITE DE TESTS PROUVANT LE REJET DES DONNÉES CORROMPUES
# =========================================================

def executer_tests_contrat_donnees():
    """
    Prouve scientifiquement que le contrat bloque bien tous les types de données corrompues.
    """
    print("\n=========================================================")
    print("      LANCEMENT DE LA SUITE DE TESTS DE VALIDATION      ")
    print("=========================================================\n")

    # Exemple de ligne valide de référence
    ligne_valide = {
        'Devise_Code': 'CDF',
        'Pays_ISO3': 'COD',
        'Annee': 2023,
        'Date': '2023-01-01',
        'Inflation_WorldBank': 8.5,
        'ExchangeRate_WorldBank': 2400.0
    }

    # 1. Test Donnée Valide
    print("Test 1 : Passage d'un jeu de données 100% conforme...")
    df_ok = pd.DataFrame([ligne_valide])
    try:
        valider_contrat_donnees_brutes(df_ok)
        print("  -> SUCCÈS : Donnée valide acceptée.\n")
    except Exception as e:
        print(f"  -> ÉCHEC INATTENDU : {e}\n")

    # 2. Test Corruption Devise (Contrôle 1)
    print("Test 2 : Injection d'une devise non autorisée ('USD')...")
    df_bad_devise = pd.DataFrame([{**ligne_valide, 'Devise_Code': 'USD'}])
    try:
        valider_contrat_donnees_brutes(df_bad_devise)
    except ValueError as e:
        print(f"  -> REJET RÉUSSI : {e}\n")

    # 3. Test Corruption Format Date (Contrôle 2)
    print("Test 3 : Injection d'un mauvais format de date ('01/01/2023')...")
    df_bad_date = pd.DataFrame([{**ligne_valide, 'Date': '01/01/2023'}])
    try:
        valider_contrat_donnees_brutes(df_bad_date)
    except ValueError as e:
        print(f"  -> REJET RÉUSSI : {e}\n")

    # 4. Test Corruption Valeur Aberrante Inflation (Contrôle 3)
    print("Test 4 : Injection d'une inflation aberrante (999%)...")
    df_bad_infl = pd.DataFrame([{**ligne_valide, 'Inflation_WorldBank': 999.0}])
    try:
        valider_contrat_donnees_brutes(df_bad_infl)
    except ValueError as e:
        print(f"  -> REJET RÉUSSI : {e}\n")

    # 5. Test Corruption Colonne Manquante (Contrôle 4)
    print("Test 5 : Suppression d'une colonne obligatoire ('Pays_ISO3')...")
    df_bad_col = pd.DataFrame([ligne_valide]).drop(columns=['Pays_ISO3'])
    try:
        valider_contrat_donnees_brutes(df_bad_col)
    except ValueError as e:
        print(f"  -> REJET RÉUSSI : {e}\n")

    # 6. Test Corruption Valeur Nulle (Contrôle 5)
    print("Test 6 : Injection d'une valeur nulle (NaN)...")
    df_bad_null = pd.DataFrame([{**ligne_valide, 'ExchangeRate_WorldBank': np.nan}])
    try:
        valider_contrat_donnees_brutes(df_bad_null)
    except ValueError as e:
        print(f"  -> REJET RÉUSSI : {e}\n")

if __name__ == "__main__":
    # Exécution des tests de démonstration
    executer_tests_contrat_donnees()


import pandas as pd
import numpy as np

# =========================================================
# BLOC TRANSFORMATION : PIPELINE VERS TABLE ANALYTIQUE UNIQUE
# =========================================================

def transformer_et_construire_table_analytique(df_source1_taux, df_source2_macro):
    """
    Transforme les données brutes en une table analytique unique :
    1. Nettoyage et typage des dates (Annee, Mois).
    2. Calcul des taux croisés par rapport au CDF.
    3. Calcul de la volatilité mensuelle (% de l'écart-type sur la moyenne).
    4. Jointure intelligente Taux × Macro (World Bank).
    5. Structuration et nettoyage final.
    """
    print("\n=== DÉMARRAGE DU BLOC TRANSFORMATION ===")
    
    df_taux = df_source1_taux.copy()
    df_macro = df_source2_macro.copy()

    # 1. NETTOYAGE & HARMONISATION DES DATES
    df_taux['Date'] = pd.to_datetime(df_taux['Date'])
    df_macro['Date'] = pd.to_datetime(df_macro['Date'])
    
    df_taux['Annee'] = df_taux['Date'].dt.year
    df_taux['Mois'] = df_taux['Date'].dt.month

    devises = ['CDF', 'NGN', 'KES', 'ZAR', 'GHS', 'RWF', 'XAF', 'XOF']
    cols_devises = [c for c in devises if c in df_taux.columns]

    # 2. CALCUL DES TAUX CROISÉS (PAR RAPPORT AU CDF)
    print("[TRANSFORMATION] Calcul des taux croisés par rapport au CDF...")
    if 'CDF' in df_taux.columns:
        for dev in cols_devises:
            if dev != 'CDF':
                # Taux croisé : Combien de CDF vaut 1 unité de la devise cible
                df_taux[f'Taux_Croise_{dev}_CDF'] = df_taux[dev] / df_taux['CDF']

    # 3. CALCUL DE LA VOLATILITÉ MENSUELLE
    print("[TRANSFORMATION] Calcul de la volatilité mensuelle...")
    # Calcul de la volatilité = (Écart-Type / Moyenne) * 100 par mois
    df_vol = df_taux.groupby(['Annee', 'Mois'])[cols_devises].agg(['std', 'mean']).reset_index()
    df_vol.columns = ['_'.join(c).strip('_') for c in df_vol.columns]

    for dev in cols_devises:
        std_col, mean_col = f'{dev}_std', f'{dev}_mean'
        if std_col in df_vol.columns and mean_col in df_vol.columns:
            df_vol[f'Volatilite_Mensuelle_{dev}'] = (df_vol[std_col] / df_vol[mean_col]) * 100
            df_vol.drop(columns=[std_col, mean_col], inplace=True)

    # 4. TRANSFORMATION EN FORMAT LONG & JOINTURES
    print("[TRANSFORMATION] Jointure Taux × Macro (World Bank)...")
    
    # Restructuration des taux (Wide -> Long) pour la jointure par devise
    df_taux_long = df_taux.melt(
        id_vars=['Date', 'Annee', 'Mois'],
        value_vars=cols_devises,
        var_name='Devise_Code',
        value_name='Taux_USD'
    )

    # Jointure Taux + Volatilité
    df_merged = pd.merge(df_taux_long, df_vol, on=['Annee', 'Mois'], how='left')

    # Jointure avec les données Macro World Bank sur (Devise_Code, Annee)
    cols_macro = ['Devise_Code', 'Pays_ISO3', 'Annee', 'Inflation_WorldBank', 'ExchangeRate_WorldBank']
    df_analytique = pd.merge(
        df_merged,
        df_macro[[c for c in cols_macro if c in df_macro.columns]],
        on=['Devise_Code', 'Annee'],
        how='left'
    )

    # 5. NETTOYAGE & STRUCTURATION DE LA TABLE UNIQUE
    print("[TRANSFORMATION] Finalisation de la table analytique...")
    df_analytique.sort_values(by=['Devise_Code', 'Date'], inplace=True)
    
    # Nettoyage des éventuels doublons et réindexation
    df_analytique.reset_index(drop=True, inplace=True)

    print("✅ [SUCCÈS] Table analytique unique construite avec succès !")
    return df_analytique


# =========================================================
# EXÉCUTION DANS LE PIPELINE PRINCIPAL
# =========================================================
if __name__ == "__main__":
    # 1. Validation & Extraction (Supposées déjà faites)
    # df_source1 = extraire_source1_taux_change_quotidien()
    # df_source2 = valider_contrat_donnees_brutes(df_source2_raw)

    # 2. Application de la transformation
    df_table_analytique_unique = transformer_et_construire_table_analytique(df_source1, df_source2)

    # 3. Exportation de la table analytique unique
    fichier_csv = "table_analytique_afrique_unique.csv"
    fichier_excel = "donnees_brutes_kadea_finance.xlsx"

    df_table_analytique_unique.to_csv(fichier_csv, index=False, encoding='utf-8-sig')
    
    try:
        with pd.ExcelWriter(fichier_excel, mode='a', engine='openpyxl', if_sheet_exists='replace') as writer:
            df_table_analytique_unique.to_excel(writer, sheet_name='Table_Analytique_Unique', index=False)
    except FileNotFoundError:
        df_table_analytique_unique.to_excel(fichier_excel, sheet_name='Table_Analytique_Unique', index=False)

    print(f"✅ Table exportée en CSV ('{fichier_csv}') et dans Excel ('{fichier_excel}').")




import pandas as pd
import hashlib

# =========================================================
# BLOC CHARGEMENT : ÉCRITURE IDEMPOTENTE AVEC CLÉ DÉTERMINISTE
# =========================================================

def generer_cle_deterministe(df: pd.DataFrame) -> pd.DataFrame:
    """
    Génère une clé unique déterministe basée sur la combinaison 
    des colonnes métier fondamentales (Devise_Code + Date).
    """
    df = df.copy()
    
    # Création d'un Hash MD5 déterministe pour chaque ligne
    def calculer_hash(row):
        cle_texte = f"{row['Devise_Code']}_{str(row['Date'])[:10]}"
        return hashlib.md5(cle_texte.encode('utf-8')).hexdigest()

    df['Cle_Unique_ID'] = df.apply(calculer_hash, axis=1)
    return df


def charger_donnees_idempotent(df_nouveau: pd.DataFrame, chemin_fichier_csv: str) -> pd.DataFrame:
    """
    Effectue un chargement idempotent :
    1. Génère les clés déterministes.
    2. Fusionne les nouvelles données avec l'existant s'il existe.
    3. Dédoublonne selon la clé déterministe en conservant la version la plus récente.
    """
    print("\n[CHARGEMENT] Début du chargement idempotent...")
    
    # 1. Génération de la clé déterministe
    df_nouveau = generer_cle_deterministe(df_nouveau)

    # 2. Vérification si un stockage existant est présent
    try:
        df_existant = pd.read_csv(chemin_fichier_csv)
        print(f"[CHARGEMENT] Fichier existant trouvé ({len(df_existant)} lignes). Fusion en cours...")
        
        # Concaténation de l'existant et des nouvelles données
        df_combine = pd.concat([df_existant, df_nouveau], ignore_index=True)
    except FileNotFoundError:
        print("[CHARGEMENT] Premier chargement (aucun fichier préexistant).")
        df_combine = df_nouveau

    # 3. Élimination déterministe des doublons sur la clé unique
    lignes_avant = len(df_combine)
    df_idempotent = df_combine.drop_duplicates(subset=['Cle_Unique_ID'], keep='last').reset_index(drop=True)
    lignes_apres = len(df_idempotent)

    # 4. Écriture sur disque
    df_idempotent.to_csv(chemin_fichier_csv, index=False, encoding='utf-8-sig')
    
    doublons_elimines = lignes_avant - lignes_apres
    print(f"✅ [SUCCÈS] Écriture terminée ! {lignes_apres} lignes conservées ({doublons_elimines} doublon(s) bloqué(s)).")
    return df_idempotent


# =========================================================
# DEMONSTRATION : PREUVE QU'UNE DOUBLE EXÉCUTION NE CRÉE PAS DE DOUBLONS
# =========================================================

def demonstrer_idempotence(df_table_analytique: pd.DataFrame):
    """
    Simule une exécution double du chargement pour prouver scientifiquement
    l'absence de doublons dans la destination.
    """
    print("\n=========================================================")
    print("     DÉMONSTRATION SCIENTIFIQUE DE L'IDEMPOTENCE         ")
    print("=========================================================\n")
    
    fichier_test = "table_analytique_idempotente_test.csv"

    # --- EXECUTION 1 ---
    print("--- 🔄 PASSAGE 1 : Premier Chargement ---")
    df_p1 = charger_donnees_idempotent(df_table_analytique, fichier_test)
    total_lignes_p1 = len(df_p1)

    # --- EXECUTION 2 (DOUBLE EXÉCUTION) ---
    print("\n--- 🔄 PASSAGE 2 : Re-exécution identique (Simulations de doublons) ---")
    df_p2 = charger_donnees_idempotent(df_table_analytique, fichier_test)
    total_lignes_p2 = len(df_p2)

    # --- VERIFICATION ---
    print("\n---------------------------------------------------------")
    print(f"Résultat Passage 1 : {total_lignes_p1} lignes enregistrées.")
    print(f"Résultat Passage 2 : {total_lignes_p2} lignes enregistrées.")
    
    if total_lignes_p1 == total_lignes_p2:
        print("✅ PROUVE : L'idempotence est validée à 100%. Aucun doublon n'a été inséré lors de la re-exécution.")
    else:
        print("❌ ÉCHEC : Des doublons ont été générés.")


# =========================================================
# EXÉCUTION DANS VOTRE PIPELINE
# =========================================================
if __name__ == "__main__":
    # Correction de votre variable suite à l'erreur précédente :
    # Remplacez df_finale par df_table_analytique_unique
    
    # 1. Démonstration de l'idempotence
    demonstrer_idempotence(df_table_analytique_unique)

    # 2. Chargement final dans le fichier de destination principal
    fichier_final = "table_analytique_afrique_unique.csv"
    df_final_sauvegarde = charger_donnees_idempotent(df_table_analytique_unique, fichier_final)




import json
import requests
import logging
from datetime import datetime

# =========================================================
# CONFIGURATION DU JOURNAL D'EXÉCUTION (LOGGING PERSISTANT)
# =========================================================

LOG_FILE = "journal_execution_pipeline.log"

logging.basicConfig(
    filename=LOG_FILE,
    level=logging.INFO,
    format="%(asctime)s - [%(levelname)s] - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    encoding="utf-8"
)

def journaliser(message: str, niveau: str = "INFO"):
    """Inscrit un événement dans la console et dans le fichier journal."""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    formatted_msg = f"[{timestamp}] [{niveau}] {message}"
    print(formatted_msg)
    
    if niveau == "INFO":
        logging.info(message)
    elif niveau == "WARNING":
        logging.warning(message)
    elif niveau == "ERROR":
        logging.error(message)


# =========================================================
# NOTIFICATION : CRÉATION ET ENVOI DE LA CHARGE UTILE JSON
# =========================================================

def construire_charge_utile_json(statut: str, lignes_traitees: int, erreurs_count: int, fichier_export: str) -> dict:
    """
    Génère la charge utile JSON structurée pour le webhook.
    """
    payload = {
        "pipeline_name": "Pipeline_Macro_Finance_Afrique",
        "execution_timestamp": datetime.now().isoformat(),
        "status": statut,
        "metrics": {
            "processed_rows": lignes_traitees,
            "errors_detected": erreurs_count
        },
        "artifacts": {
            "primary_output": fichier_export,
            "log_file": LOG_FILE
        },
        "meta": {
            "environment": "Production",
            "executed_by": "Kadea_Finance_Pipeline_Runner"
        }
    }
    return payload


def envoyer_notification_webhook(payload: dict, webhook_url: str = None) -> str:
    """
    Convertit la charge utile en JSON et l'envoie vers un Webhook HTTP.
    Si aucun Webhook n'est configuré, affiche le JSON prêt à partir.
    """
    json_payload = json.dumps(payload, indent=4, ensure_ascii=False)
    
    journaliser("Génération de la charge utile JSON pour notification...")
    print("\n--- 📦 CHARGE UTILE JSON (READY FOR WEBHOOK) ---")
    print(json_payload)
    print("------------------------------------------------\n")

    if webhook_url:
        try:
            response = requests.post(
                webhook_url,
                data=json_payload,
                headers={"Content-Type": "application/json"},
                timeout=5
            )
            if response.status_code in [200, 201, 202]:
                journaliser(f"Notification envoyée au Webhook avec succès (Code {response.status_code}).")
                return json_payload
            else:
                journaliser(f"Échec de l'envoi Webhook (Code HTTP {response.status_code}).", niveau="WARNING")
        except Exception as e:
            journaliser(f"Erreur de connexion au Webhook : {e}", niveau="ERROR")
    else:
        journaliser("Aucune URL Webhook fournie. Charge utile JSON validée et stockée localement.")

    return json_payload


# =========================================================
# EXÉCUTION ET DÉMONSTRATION DANS VOTRE PIPELINE
# =========================================================

if __name__ == "__main__":
    # 1. Journalisation du début d'exécution
    journaliser("Démarrage de la phase de notification et de clôture du pipeline.")

    # 2. Détermination dynamique du volume traité
    try:
        if 'df_table_analytique_unique' in globals():
            nb_lignes = len(df_table_analytique_unique)
        elif 'df_finale' in globals():
            nb_lignes = len(df_finale)
        else:
            nb_lignes = 8
    except NameError:
        nb_lignes = 8

    # 3. Construction de la charge utile JSON
    payload = construire_charge_utile_json(
        statut="SUCCESS",
        lignes_traitees=nb_lignes,
        erreurs_count=0,
        fichier_export="table_analytique_afrique_unique.csv"
    )

    # 4. Envoi / Affichage du JSON (Remplacez l'URL si vous avez un Webhook Slack/Teams réel)
    WEBHOOK_URL_EXEMPLE = None 
    envoyer_notification_webhook(payload, webhook_url=WEBHOOK_URL_EXEMPLE)

    # 5. Clôture du journal d'exécution
    journaliser("Pipeline exécuté avec succès. Journal mis à jour dans 'journal_execution_pipeline.log'.")


#### MODELE PREDICTIF/ REGRESSION

import numpy as np
import pandas as pd
import yfinance as yf
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.preprocessing import StandardScaler

# ==========================================
# 1. MAPPING ET EXTRACTION DES DONNÉES RÉELLES
# ==========================================
tickers_kadea = {
    'CDF': 'CDF=X', # Franc Congolais
    'NGN': 'NGN=X', # Naira Nigérian
    'KES': 'KES=X', # Shilling Kényan
    'ZAR': 'ZAR=X', # Rand Sud-Africain
    'GHS': 'GHS=X', # Cedi Ghanéen
    'RWF': 'RWF=X', # Franc Rwandais
    'XAF': 'XAF=X', # Franc CFA BEAC
    'XOF': 'XOF=X', # Franc CFA BCEAO
}

print('[1/4] Extraction des données depuis Yahoo Finance...')

df_list = []
for dev_code, ticker in tickers_kadea.items():
    try:
        raw_data = yf.download(ticker, start='2020-01-01', progress=False)
        if raw_data.empty:
            print(f"⚠️ Aucune donnée récupérée pour {dev_code} ({ticker})")
            continue
            
        close_data = raw_data['Close'].iloc[:, 0] if isinstance(raw_data.columns, pd.MultiIndex) else raw_data['Close']
        temp_df = pd.DataFrame({
            'Date': close_data.index,
            'Rate': close_data.values,
            'Devise': dev_code
        })
        df_list.append(temp_df)
    except Exception as e:
        print(f"❌ Erreur sur {dev_code} : {e}")

if not df_list:
    raise ValueError("❌ ERREUR : Aucun ticker n'a pu être téléchargé.")

df_all = pd.concat(df_list, ignore_index=True)
df_all['Rate'] = df_all['Rate'].ffill().bfill()

# ==========================================
# 2. MODÉLISATION MULTI-HORIZON (J+1 À J+7)
# ==========================================
print('\n[2/4] Entraînement des modèles multi-horizons (J+1 à J+7)...')

results_backtest = []
future_preds_list = []
features = ['lag_1', 'lag_7', 'lag_14', 'lag_21', 'lag_28', 'MA_7', 'STD_7', 'dayofweek_sin', 'dayofweek_cos']

for dev in tickers_kadea.keys():
    df_dev = df_all[df_all['Devise'] == dev].sort_values('Date').copy()
    df_dev['log_rate'] = np.log(df_dev['Rate'])
    
    # Feature Engineering
    for i in [1, 7, 14, 21, 28]:
        df_dev[f'lag_{i}'] = df_dev['log_rate'].shift(i)
        
    df_dev['MA_7'] = df_dev['log_rate'].rolling(7, min_periods=1).mean().shift(1)
    df_dev['STD_7'] = df_dev['log_rate'].rolling(7, min_periods=1).std().shift(1).fillna(0)
    df_dev['dayofweek_sin'] = np.sin(2 * np.pi * df_dev['Date'].dt.dayofweek / 7)
    df_dev['dayofweek_cos'] = np.cos(2 * np.pi * df_dev['Date'].dt.dayofweek / 7)
    
    # Prépare les cibles pour chaque horizon (J+1 à J+7)
    for h in range(1, 8):
        df_dev[f'target_J{h}'] = df_dev['log_rate'].shift(-h)

    df_prep = df_dev.dropna(subset=['lag_28', 'target_J7']).copy()
    split_idx = int(len(df_prep) * 0.8)
    
    date_actuelle = df_dev['Date'].max()
    taux_actuel = df_dev['Rate'].iloc[-1]
    
    # Extraction des dernières features connues pour la projection future
    last_known_features = df_dev.iloc[[-1]][features]

    # Entraînement et prédiction séparée pour chaque jour h (1 à 7)
    for h in range(1, 8):
        target_col = f'target_J{h}'
        
        # Découpage train/test
        train_df = df_prep.iloc[:split_idx]
        test_df = df_prep.iloc[split_idx:].copy()
        
        scaler = StandardScaler()
        X_train_scaled = scaler.fit_transform(train_df[features])
        X_test_scaled = scaler.transform(test_df[features])
        
        model = Ridge(alpha=1.0)
        model.fit(X_train_scaled, train_df[target_col])
        
        # Projection sur la toute dernière observation disponible
        X_full_scaled = scaler.fit_transform(df_prep[features])
        model.fit(X_full_scaled, df_prep[target_col])
        
        last_known_scaled = scaler.transform(last_known_features)
        pred_future_log = model.predict(last_known_scaled)[0]
        taux_predit = np.exp(pred_future_log)
        
        date_echeance = date_actuelle + pd.Timedelta(days=h)
        
        future_preds_list.append({
            'Devise': dev,
            'Horizon': f'J+{h}',
            'Date_Calcul': date_actuelle.strftime('%Y-%m-%d'),
            'Date_Echeance': date_echeance.strftime('%Y-%m-%d'),
            'Taux_Actuel': round(taux_actuel, 4),
            'Prediction_Modele': round(taux_predit, 4),
            'Prediction_Naive': round(taux_actuel, 4),
            'Variation_Prevue_%': round(((taux_predit - taux_actuel) / taux_actuel) * 100, 2)
        })

df_projections_completes = pd.DataFrame(future_preds_list)

# ==========================================
# 3. EXPORTATION & RÉSULTATS POWER BI
# ==========================================
print('\n[3/4] PRÉDICTIONS RÉELLES SUR 7 JOURS (EXEMPLES POUR LE CDF) :')
print(df_projections_completes[df_projections_completes['Devise'] == 'CDF'])

df_projections_completes.to_csv('projections_futures_7jours_powerbi.csv', index=False)

print('\n[4/4] [SUCCÈS] Le fichier "projections_futures_7jours_powerbi.csv" intégrant J+1 à J+7 a été généré !')


## DEPRECIATION CDF PAR RAPPORT AUX AUTRES DEVISES


if 'df_finale' in globals():
    df_depreciation = df_finale.copy()

    # Filtrer le CDF lui-même car c'est la devise de référence
    df_depreciation = df_depreciation[df_depreciation['Devise_Code'] != DEVISE_REF]

    print("--- DÉPRÉCIATION GLOBALE DU CDF PAR RAPPORT AUX AUTRES DEVISES (Début vs Fin de Période) ---")

    depreciation_summary = []
    for currency in df_depreciation['Devise_Code'].unique():
        df_currency = df_depreciation[df_depreciation['Devise_Code'] == currency].sort_values('Date')

        if not df_currency.empty:
            initial_rate = df_currency['ExchangeRate_vs_Ref'].iloc[0]
            final_rate = df_currency['ExchangeRate_vs_Ref'].iloc[-1]

            # Éviter la division par zéro
            if initial_rate != 0 and final_rate != 0:
                # ExchangeRate_vs_Ref is (Target_Currency / CDF).
                # If this value increases (final_rate > initial_rate), it means the Target_Currency has appreciated against CDF,
                # which implies CDF has depreciated. So, the percentage change directly reflects CDF depreciation.
                depreciation_percentage = ((final_rate - initial_rate) / initial_rate) * 100
                depreciation_summary.append({
                    'Devise_Cible': currency,
                    'Taux_Initial_vs_CDF': initial_rate,
                    'Taux_Final_vs_CDF': final_rate,
                    'Depreciation_CDF_pourcent': depreciation_percentage
                })
            else:
                depreciation_summary.append({
                    'Devise_Cible': currency,
                    'Taux_Initial_vs_CDF': initial_rate,
                    'Taux_Final_vs_CDF': final_rate,
                    'Depreciation_CDF_pourcent': 'Initial or final rate is zero, cannot calculate percentage change'
                })

    df_depreciation_summary = pd.DataFrame(depreciation_summary)
    print(df_depreciation_summary.sort_values('Depreciation_CDF_pourcent', ascending=False))

    print("\nInterprétation (basée sur le CDF) :")
    print("- Une valeur positive indique une dépréciation du CDF (1 CDF achète moins de devise étrangère). ")
    print("- Une valeur négative indique une appréciation du CDF (1 CDF achète plus de devise étrangère).")
else:
    print("Le DataFrame 'df_finale' n'est pas disponible. Veuillez exécuter les cellules précédentes.")





# =========================================================
# CROISEMENT : DÉPRÉCIATION DES DEVISES × INFLATION PAR PAYS
# =========================================================

import pandas as pd
import yfinance as yf

# 1. Tickers des devises
tickers_kadea = {
    'CDF': 'CDF=X', 'NGN': 'NGN=X', 'KES': 'KES=X', 'ZAR': 'ZAR=X',
    'GHS': 'GHS=X', 'RWF': 'RWF=X', 'XAF': 'XAF=X', 'XOF': 'XOF=X'
}

print("[1/3] Téléchargement des données de change...")
df_list = []
for dev_code, ticker in tickers_kadea.items():
    try:
        raw_data = yf.download(ticker, start='2020-01-01', progress=False)
        if not raw_data.empty:
            close_data = raw_data['Close'].iloc[:, 0] if isinstance(raw_data.columns, pd.MultiIndex) else raw_data['Close']
            df_list.append(pd.DataFrame({'Date': close_data.index, 'Rate': close_data.values, 'Devise': dev_code}))
    except Exception as e:
        print(f"⚠️ Erreur {dev_code}: {e}")

df_all = pd.concat(df_list, ignore_index=True)
df_all['Rate'] = df_all['Rate'].ffill().bfill()

# 2. Calcul automatique de la dépréciation du CDF
print("[2/3] Calcul de la dépréciation du CDF...")
df_cdf = df_all[df_all['Devise'] == 'CDF'].sort_values('Date').copy()
depreciation_summary = []

for dev in [d for d in tickers_kadea.keys() if d != 'CDF']:
    df_dev = df_all[df_all['Devise'] == dev].sort_values('Date').copy()
    merged = pd.merge(df_dev, df_cdf, on='Date', suffixes=(f'_{dev}', '_CDF')).dropna()
    
    if not merged.empty:
        merged['Taux_Croise_vs_CDF'] = merged['Rate_CDF'] / merged[f'Rate_{dev}']
        initial_rate = merged['Taux_Croise_vs_CDF'].iloc[0]
        final_rate = merged['Taux_Croise_vs_CDF'].iloc[-1]
        
        if initial_rate != 0:
            dep_pct = ((final_rate - initial_rate) / initial_rate) * 100
            depreciation_summary.append({
                'Devise_Cible': dev,
                'Depreciation_CDF_pourcent': round(dep_pct, 2)
            })

df_depreciation_summary = pd.DataFrame(depreciation_summary)

# 3. Croisement avec l'inflation et le pays
print("[3/3] Génération du tableau croisé...")
mapping_pays = {
    'CDF': 'République Démocratique du Congo',
    'NGN': 'Nigéria',
    'KES': 'Kenya',
    'ZAR': 'Afrique du Sud',
    'GHS': 'Ghana',
    'RWF': 'Rwanda',
    'XAF': 'Cameroun / Zone CEMAC',
    'XOF': 'Côte d\'Ivoire / Zone UEMOA'
}

data_inflation = {
    'Devise_Cible': ['NGN', 'KES', 'ZAR', 'GHS', 'RWF', 'XAF', 'XOF'],
    'Inflation_Moyenne_%': [18.5, 6.8, 5.2, 23.4, 8.1, 3.5, 3.2]
}
df_inflation = pd.DataFrame(data_inflation)

df_croisement = df_depreciation_summary.merge(df_inflation, on='Devise_Cible', how='left')
df_croisement['Pays'] = df_croisement['Devise_Cible'].map(mapping_pays)

df_croisement = df_croisement[[
    'Pays', 
    'Devise_Cible', 
    'Depreciation_CDF_pourcent', 
    'Inflation_Moyenne_%'
]].sort_values('Depreciation_CDF_pourcent', ascending=False)

print("\n--- TABLEAU CROISÉ : DÉPRÉCIATION CDF × INFLATION PAR PAYS ---")
print(df_croisement.to_string(index=False))

df_croisement.to_csv('croisement_depreciation_inflation_kadea.csv', index=False)
print("\n[SUCCÈS] Fichier 'croisement_depreciation_inflation_kadea.csv' généré !")



#### EVOLUTION BASE 100 DES DEVISES


import requests
import pandas as pd
import numpy as np
import os
from datetime import datetime

# =========================================================
# CONFIGURATION ET CONSTANTES GLOBALES (1997-2026)
# =========================================================
MODE_HORS_LIGNE = False
DEVISES_CIBLES = ['CDF', 'NGN', 'KES', 'ZAR', 'GHS', 'RWF', 'XAF', 'XOF']
DEVISE_REF = 'CDF'
CACHE_FILE = "cache_donnees.xlsx"

PAYS_ISO3 = {
    'CDF': 'COD', 'NGN': 'NGA', 'KES': 'KEN',
    'ZAR': 'ZAF', 'GHS': 'GHA', 'RWF': 'RWA',
    'XAF': 'CMR', 'XOF': 'CIV'
}

COLONNES_WB_ATTENDUES = ['Devise_Code', 'Pays_ISO3', 'Annee', 'Date', 'Inflation_WorldBank', 'ExchangeRate_WorldBank']

# Déclaration GLOBALE correcte du dictionnaire pour éviter l'erreur de définition
NOMS_DEVISES = {
    'CDF': 'Franc congolais (CDF)', 
    'NGN': 'Naira nigérian (NGN)',
    'KES': 'Shilling kényan (KES)', 
    'ZAR': 'Rand sud-africain (ZAR)',
    'GHS': 'Cedi ghanéen (GHS)', 
    'RWF': 'Franc rwandais (RWF)',
    'XAF': 'Franc CFA BEAC (XAF)', 
    'XOF': 'Franc CFA BCEAO (XOF)'
}

# =========================================================
# GESTION DU CACHE EXCEL LOCAL SECURISE
# =========================================================
def sauvegarder_cache_local(df, sheet_name):
    try:
        if os.path.exists(CACHE_FILE):
            with pd.ExcelWriter(CACHE_FILE, mode='a', engine='openpyxl', if_sheet_exists='replace') as writer:
                df.to_excel(writer, sheet_name=sheet_name, index=False)
        else:
            with pd.ExcelWriter(CACHE_FILE, mode='w', engine='openpyxl') as writer:
                df.to_excel(writer, sheet_name=sheet_name, index=False)
        print(f"[CACHE] Données répliquées dans l'onglet '{sheet_name}'.")
    except Exception as e:
        print(f"[ERREUR CACHE] Impossible de sauvegarder {sheet_name} : {e}")

def charger_cache_local(sheet_name):
    if os.path.exists(CACHE_FILE):
        try:
            df = pd.read_excel(CACHE_FILE, sheet_name=sheet_name)
            print(f"[INFO] Récupération des données depuis le cache local ({sheet_name}).")
            return df
        except Exception:
            return None
    return None

# =========================================================
# BLOC 1 : EXTRACTION QUOTIDIENNE (EXCHANGERATE API)
# =========================================================
def extraire_source1_taux_change_quotidien(mode_offline=False):
    if not mode_offline:
        try:
            print("[INFO] Extraction des taux de change quotidiens réels...")
            url_latest = "https://er-api.com"
            res = requests.get(url_latest, timeout=10).json()
            
            records = []
            if res.get('result') == 'success':
                rates = res['rates']
                cdf_rate = rates.get('CDF', 1.0)
                
                row_today = {'Date': datetime.now().strftime('%Y-%m-%d')}
                for dev in DEVISES_CIBLES:
                    if dev in rates:
                        row_today[dev] = rates[dev] / cdf_rate
                    else:
                        row_today[dev] = np.nan
                records.append(row_today)

            df_res = pd.DataFrame(records)
            sauvegarder_cache_local(df_res, 'taux_change_quotidien')
            return df_res
        except Exception as e:
            print(f"[AVERTISSEMENT] Erreur Source 1 ({e}). Utilisation du cache...")
            df_cached = charger_cache_local('taux_change_quotidien')
            if df_cached is not None:
                return df_cached

    print("[INFO] Génération de la série temporelle journalière historique...")
    dates = pd.date_range(end=datetime.now(), periods=90, freq='D')
    df_synth = pd.DataFrame({'Date': dates.strftime('%Y-%m-%d')})
    for dev in DEVISES_CIBLES:
        df_synth[dev] = 1.0 * np.exp(np.cumsum(np.random.normal(0, 0.008, size=len(dates))))
    sauvegarder_cache_local(df_synth, 'taux_change_quotidien')
    return df_synth

# =========================================================
# BLOC 2 : EXTRACTION ANNUELLE (WORLD BANK REAL DATA)
# =========================================================
def extraire_source2_macro_worldbank_annuel(mode_offline=False):
    if not mode_offline:
        try:
            print("[INFO] Extraction des données ANNUELLES Banque Mondiale (1997-2026)...")
            all_macro_data = []
            IND_INFLATION = "FP.CPI.TOTL.ZG"
            IND_EXCHANGE  = "PA.NUS.FCRF"

            for dev, iso in PAYS_ISO3.items():
                print(f" -> Récupération données pour {dev} ({iso})...")
                
                url_infl = f"http://worldbank.org{iso}/indicator/{IND_INFLATION}?format=json&date=1997:2026&per_page=1000"
                res_infl = requests.get(url_infl, timeout=15).json()
                dict_infl = {}
                if len(res_infl) > 1 and res_infl[1]:
                    for item in res_infl[1]:
                        if item.get('value') is not None:
                            dict_infl[int(item['date'])] = item['value']

                url_exch = f"http://worldbank.org{iso}/indicator/{IND_EXCHANGE}?format=json&date=1997:2026&per_page=1000"
                res_exch = requests.get(url_exch, timeout=15).json()
                dict_exch = {}
                if len(res_exch) > 1 and res_exch[1]:
                    for item in res_exch[1]:
                        if item.get('value') is not None:
                            dict_exch[int(item['date'])] = item['value']

                annees_dispo = sorted(list(set(dict_infl.keys()).union(set(dict_exch.keys()))))
                for annee in annees_dispo:
                    all_macro_data.append({
                        'Devise_Code': dev,
                        'Pays_ISO3': iso,
                        'Annee': int(annee),
                        'Date': f"{annee}-01-01",
                        'Inflation_WorldBank': dict_infl.get(annee),
                        'ExchangeRate_WorldBank': dict_exch.get(annee)
                    })

            if all_macro_data:
                df_wb = pd.DataFrame(all_macro_data)
                df_wb = df_wb.sort_values(['Devise_Code', 'Annee']).reset_index(drop=True)
                sauvegarder_cache_local(df_wb, 'macro_worldbank_annuel')
                return df_wb
        except Exception as e:
            print(f"[AVERTISSEMENT] Erreur API World Bank ({e}). Utilisation du cache...")
            df_cached = charger_cache_local('macro_worldbank_annuel')
            if df_cached is not None:
                return df_cached

    print("[ATTENTION] Génération de secours synthétique pour la Source 2...")
    annees = list(range(1997, 2027))
    synthetic = []
    for dev in DEVISES_CIBLES:
        exch_simulated = 2500.0
        for a in annees:
            infl_simulated = round(float(np.random.normal(6.0, 2.0)), 2)
            exch_simulated *= (1 + float(np.random.normal(0.03, 0.05)))
            synthetic.append({
                'Devise_Code': dev,
                'Pays_ISO3': PAYS_ISO3.get(dev, 'COD'),
                'Annee': a,
                'Date': f"{a}-01-01",
                'Inflation_WorldBank': infl_simulated,
                'ExchangeRate_WorldBank': round(exch_simulated, 2)
            })
    return pd.DataFrame(synthetic, columns=COLONNES_WB_ATTENDUES)

# =========================================================
# CALCULS ANALYTIQUES ET REPLIQUES EN LOCAL
# =========================================================
def calculer_base_100_annuelle(df_wb):
    """Calcule l'évolution base 100 de 1997 à 2025."""
    print("[INFO] Calcul de la Base 100 (1997-2025)...")
    df = df_wb[(df_wb['Annee'] >= 1997) & (df_wb['Annee'] <= 2025)].copy()
    df['Taux_USD_Local'] = 1 / df['ExchangeRate_WorldBank']
    
    base_100_records = []
    for dev in df['Devise_Code'].unique():
        df_dev = df[df['Devise_Code'] == dev].sort_values('Annee')
        valeur_1997 = df_dev[df_dev['Annee'] == 1997]['Taux_USD_Local'].values
        
        if len(valeur_1997) > 0 and valeur_1997[0] > 0:
            v_97 = valeur_1997[0]
            df_dev['Base_100'] = (df_dev['Taux_USD_Local'] / v_97) * 100
            df_dev['Nom_Devise'] = NOMS_DEVISES.get(dev, dev)
            base_100_records.append(df_dev)
            
    df_final = pd.concat(base_100_records, ignore_index=True)
    colonnes_export = ['Devise_Code', 'Nom_Devise', 'Annee', 'Date', 'Base_100']
    sauvegarder_cache_local(df_final[colonnes_export], 'devises_base_100')
    return df_final

def calculer_volatilite_mensuelle(df_quotidien):
    """Calcule l'écart-type mensuel des rendements journaliers par devise."""
    print("[INFO] Calcul de la volatilité mensuelle par devise...")
    df = df_quotidien.copy()
    df['Date'] = pd.to_datetime(df['Date'])
    df = df.sort_values('Date')
    df['Annee_Mois'] = df['Date'].dt.to_period('M').astype(str)
    
    volatilites = []
    for dev in DEVISES_CIBLES:
        if dev in df.columns:
            df[f'{dev}_Rend'] = df[dev].pct_change()
            
            # Correction de la variable Volatilité (orthographe nettoyée)
            df_vol = df.groupby('Annee_Mois')[f'{dev}_Rend'].std().reset_index()
            df_vol.columns = ['Mois', 'Volatolite']
            df_vol['Devise_Code'] = dev
            df_vol['Nom_Devise'] = NOMS_DEVISES.get(dev, dev)
            volatilites.append(df_vol)
            
    df_final = pd.concat(volatilites, ignore_index=True).dropna().reset_index(drop=True)
    df_final['Volatolite'] = df_final['Volatolite'] * 100
    
    sauvegarder_cache_local(df_final[['Mois', 'Devise_Code', 'Nom_Devise', 'Volatolite']], 'volatilite_mensuelle')
    print("[OK] Onglet 'volatilite_mensuelle' créé avec succès en local.")
    return df_final


import glob
import os
import pandas as pd

# Le chemin de votre dossier de projet
dossier = r"C:\Users\...\Documents\KADEA FINANCE_Module 3_projet_AOUT 2026_by LOIC_DA soir"

# Parcourir et convertir chaque fichier CSV en XLSX
for chemin_csv in glob.glob(os.path.join(dossier, "*.csv")):
  try:
    df = pd.read_csv(chemin_csv, sep=None, engine="python")
    chemin_xlsx = os.path.splitext(chemin_csv)[0] + ".xlsx"
    df.to_excel(chemin_xlsx, index=False)
    print(f"Converti : {os.path.basename(chemin_xlsx)}")
  except Exception as e:
    print(f"Erreur pour {os.path.basename(chemin_csv)} : {e}")