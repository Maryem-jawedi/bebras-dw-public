"""Copie dans powerbi/data/ uniquement les tables utiles au rapport Power BI (modèle en constellation + tables gold).

Usage (après tools/run_local.py) :  python tools/export_powerbi.py
Power BI : Obtenir les données -> Dossier -> powerbi/data  (aucune table bronze/silver/dq à trier).
"""
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC, DST = ROOT / "local_out", ROOT / "powerbi" / "data"

TABLES = [
    # dimensions
    "dim_annee", "dim_etablissement", "dim_equipe", "dim_candidat", "dim_task", "dim_competence",
    # faits
    "fact_participation_equipe", "fact_resultat_task", "fact_competence", "fact_connectivite",
    # data marts gold / extensions
    "gold_profil_etablissement", "gold_priorite_etablissement", "gold_cluster_etablissement",
    "gold_profil_region", "gold_qualite_controles",
]

if DST.exists():
    shutil.rmtree(DST)          # repart d'un dossier propre : pas de vieille table oubliée
DST.mkdir(parents=True)
manquantes = []
for t in TABLES:
    f = SRC / f"{t}.parquet"
    if f.exists():
        shutil.copy2(f, DST / f.name)
    else:
        manquantes.append(t)
print(f"{len(TABLES) - len(manquantes)} tables copiées dans {DST}")
if manquantes:
    print("MANQUANTES (lancer le notebook correspondant) :", ", ".join(manquantes))
