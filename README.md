# Learning Analytics BEBRAS – Data Warehouse (Databricks + Power BI)

> **English summary.** End-to-end BI project on the Tunisian BEBRAS informatics contest: a medallion
> pipeline (bronze → silver → gold) in PySpark on Databricks turns ~72,000 student answers into a
> constellation-schema data warehouse (6 dimensions, 4 fact tables, 53 automated quality checks),
> explored in an 8-page Power BI report. A K-Means model (Spark ML) segments schools by performance
> and Internet connectivity. Documentation is in French.

Projet de synthèse BI – II3-GL (ENSI), 2026-27.

> **Données non incluses.** Les fichiers sources du concours (`fichier_merged.csv`,
> `Score_par_competenceFinal.csv`, `df_couverture.csv`) et les tables générées pour Power BI ne sont
> pas publiés : ils restent la propriété de l'organisateur. Seuls les référentiels créés par l'équipe
> (`data/ref_*.csv`) sont fournis. Pour exécuter le pipeline, déposer les fichiers sources dans le Volume `raw`.

**Équipe** : Amine Essid (@Daehkcarc-sys) · Maryem Jawedi (@Maryem-jawedi) — répartition détaillée dans [`docs/TEAM_SPLIT.md`](docs/TEAM_SPLIT.md)

## Architecture (médaillon)

```
data/*.csv ──► Bronze (brut, tout en string) ──► Silver (nettoyé, typé, rapproché) ──► Gold (schéma en constellation) ──► Power BI
```

| Notebook | Couche | Responsable | État |
|---|---|---|---|
| `notebooks/01_bronze_ingestion.py` | Bronze | @Daehkcarc-sys | ✅ testé |
| `notebooks/02a_silver_scores.py` | Silver – scores, équipes, compétences | @Daehkcarc-sys | ✅ testé |
| `notebooks/02b_silver_couverture.py` | Silver – connectivité | @Maryem-jawedi | ✅ testé |
| `notebooks/03_silver_etablissement.py` | Silver – référentiel unique des établissements | @Daehkcarc-sys | ✅ testé |
| `notebooks/04_gold_star_schema.py` | Gold – constellation (6 dim, 4 faits, PK/FK) | @Daehkcarc-sys | ✅ testé |
| `notebooks/05_gold_profils_extensions.py` | Gold – profils, extensions 1 & 3 | @Daehkcarc-sys | ✅ testé |
| `notebooks/06_clustering.py` | Gold – extension 2 (K-Means) | @Maryem-jawedi | ✅ testé |

Ordre d'exécution : 01 → 02a → 02b → 03 → 04 → 05 → 06. Le 03 a besoin de `silver_couverture` (02b).

Documents : [`docs/livrable2_conception_dw.md`](docs/livrable2_conception_dw.md) (conception) ·
[`docs/dictionnaire_donnees.md`](docs/dictionnaire_donnees.md) (généré) ·
[`powerbi/GUIDE_POWERBI.md`](powerbi/GUIDE_POWERBI.md) + [`powerbi/mesures.dax`](powerbi/mesures.dax)

## Données (`data/`)

| Fichier | Grain | Remarques |
|---|---|---|
| `fichier_merged.csv` | candidat × exercice (72 224 lignes) | séparateur `;`, accents doublement encodés (`Ã©`), 168 lignes avec ID en notation scientifique |
| `Score_par_competenceFinal.csv` | candidat (6 902) | 2 lignes d'en-tête = correspondance compétences CT → raisonnement scientifique ; les scores = somme exacte des points de `fichier_merged` (sert de contrôle) |
| `df_couverture.csv` | établissement × année (196) | séparateur `,`, années 2016/2017, connectivité ; champ Gouvernorat non fiable |
| `ref_*.csv` | référentiels créés par l'équipe (seuls fichiers publiés) | ville → gouvernorat, gouvernorat → région, alias d'établissements validés |

## Lancer sur Databricks Free Edition

1. Workspace → **Import** → fichier `.py` du dossier `notebooks/` (s'ouvre comme notebook).
2. Exécuter la 1re cellule de `01_bronze_ingestion` (crée `workspace.bebras` et le Volume `raw`).
3. Catalog → `workspace` → `bebras` → `raw` → **Upload to this volume** : déposer tous les fichiers de `data/`.
4. Exécuter les notebooks dans l'ordre (voir ci-dessus).

## Tester en local (sans Databricks)

`tools/run_local.py` exécute les notebooks avec PySpark local (Delta/Unity Catalog remplacés par des vues en mémoire)
et sauvegarde chaque table en Parquet dans `local_out/` (exploitable dans Power BI Desktop).

```bash
# Java 11 ou 17 requis. Sous Windows, le venv doit être dans un chemin sans accents ni espaces.
uv venv --python 3.11 C:/venvs/bebras
uv pip install --python C:/venvs/bebras/Scripts/python.exe pyspark==3.5.3 pandas pyarrow rapidfuzz scikit-learn
# Un notebook par commande (chaque exécution relit les tables précédentes depuis local_out/) :
for nb in notebooks/0*.py; do C:/venvs/bebras/Scripts/python.exe tools/run_local.py "$nb"; done
python tools/gen_dictionnaire.py   # régénère docs/dictionnaire_donnees.md
```

## Conventions

* Une branche par tâche (`feat/silver-couverture`, …) puis Pull Request relue par l'autre membre.
* Notebooks au format *source* Databricks (`.py`) : lisibles dans Git, diff propre.
* Noms de tables : `bronze_*`, `silver_*`, `dim_*`, `fact_*` dans `workspace.bebras`.
