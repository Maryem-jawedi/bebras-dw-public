# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze : ingestion brute des sources BEBRAS
# MAGIC
# MAGIC **Rôle de la couche Bronze** : copier les fichiers sources dans des tables Delta *sans les corriger*.
# MAGIC On garde une trace fidèle de la source (audit, rejouabilité). Tout le nettoyage se fait en Silver.
# MAGIC
# MAGIC Choix importants :
# MAGIC * **Toutes les colonnes en `string`** : `inferSchema` transformerait les `id_candidat` (18 chiffres) en `double`
# MAGIC   et perdrait des chiffres. On typera explicitement en Silver.
# MAGIC * **Noms de colonnes normalisés** (snake_case, sans accents/espaces/apostrophes) : Delta refuse certains caractères.
# MAGIC * **Colonnes techniques** `_source_file` et `_ingested_at` pour la traçabilité.
# MAGIC
# MAGIC Sources (à téléverser dans le Volume `/Volumes/workspace/bebras/raw/`) :
# MAGIC | Fichier | Séparateur | Contenu |
# MAGIC |---|---|---|
# MAGIC | `fichier_merged.csv` | `;` | 1 ligne = candidat × exercice (score, établissement, compétences CT) |
# MAGIC | `Score_par_competenceFinal.csv` | `;` | 1 ligne = candidat, score par compétence CT. **2 lignes d'en-tête en plus** = mapping CT → raisonnement scientifique |
# MAGIC | `df_couverture.csv` | `,` | 1 ligne = établissement × année, connectivité |

# COMMAND ----------

# MAGIC %md ## 0. Paramètres et création du schéma / Volume

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "bebras"
VOLUME = "raw"
RAW_PATH = globals().get("RAW_PATH_OVERRIDE") or f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"  # override = exécution locale

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

# Après la première exécution : Catalog > workspace > bebras > raw > "Upload to this volume"
# puis déposer les 3 CSV et relancer.
display(dbutils.fs.ls(RAW_PATH))

# COMMAND ----------

# MAGIC %md ## 1. Utilitaires

# COMMAND ----------

import re
import unicodedata
from pyspark.sql import functions as F


def to_snake(name: str) -> str:
    """'Connexion de l'établissement' -> 'connexion_de_l_etablissement'"""
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    name = re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()
    return name or "col"


def normalize_columns(df):
    seen = {}
    new_cols = []
    for c in df.columns:
        n = to_snake(c)
        if n in seen:  # éviter les doublons après normalisation
            seen[n] += 1
            n = f"{n}_{seen[n]}"
        else:
            seen[n] = 0
        new_cols.append(n)
    return df.toDF(*new_cols)


def add_audit(df, file_name):
    return (df.withColumn("_source_file", F.lit(file_name))
              .withColumn("_ingested_at", F.current_timestamp()))


def write_bronze(df, table):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.{SCHEMA}.{table}"))
    print(f"{table}: {spark.table(f'{CATALOG}.{SCHEMA}.{table}').count()} lignes")

# COMMAND ----------

# MAGIC %md ## 2. `fichier_merged.csv` → `bronze_scores_task`

# COMMAND ----------

merged_raw = (spark.read
              .option("header", "true")
              .option("sep", ";")
              .option("inferSchema", "false")   # tout en string
              .option("encoding", "UTF-8")
              .csv(f"{RAW_PATH}/fichier_merged.csv"))

bronze_scores_task = add_audit(normalize_columns(merged_raw), "fichier_merged.csv")
bronze_scores_task.printSchema()
write_bronze(bronze_scores_task, "bronze_scores_task")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `Score_par_competenceFinal.csv` → `bronze_scores_competence` + `bronze_mapping_ct_sr`
# MAGIC
# MAGIC Ce fichier a **3 lignes d'en-tête** :
# MAGIC 1. `Sub skills of RL/SR` : catégorie de raisonnement scientifique (SR) associée à chaque compétence CT
# MAGIC 2. `Sub SR` : sous-compétence SR associée
# MAGIC 3. `id_candidat; ...` : le vrai en-tête des données
# MAGIC
# MAGIC Les lignes 1-2 sont une **table de correspondance** CT → SR : on les isole dans leur propre table.
# MAGIC C'est elle qui permettra l'analyse « raisonnement scientifique » demandée par le sujet.

# COMMAND ----------

SCORE_FILE = "Score_par_competenceFinal.csv"

# Les Volumes sont montés comme un système de fichiers : on lit les 3 premières lignes en Python pur
# (Spark ne garantit pas l'ordre des lignes, donc on ne s'y fie pas pour l'en-tête).
with open(f"{RAW_PATH}/{SCORE_FILE}", encoding="utf-8-sig") as f:
    line_sr_cat, line_sr_sub, line_header = [next(f).rstrip("\r\n").split(";") for _ in range(3)]

ct_skills = line_header[1:]
# `ordre` = position de la colonne dans le fichier : Spark ne garantit pas l'ordre des lignes,
# et on en aura besoin en Silver (cellules fusionnées Excel -> catégories vides à propager).
mapping_rows = [
    (i + 1, ct.strip(), cat.strip() or None, sub.strip() or None)
    for i, (ct, cat, sub) in enumerate(zip(ct_skills, line_sr_cat[1:], line_sr_sub[1:]))
]
bronze_mapping = add_audit(
    spark.createDataFrame(mapping_rows,
                          "ordre int, competence_ct string, categorie_sr string, sous_competence_sr string"),
    SCORE_FILE)
display(bronze_mapping)
write_bronze(bronze_mapping, "bronze_mapping_ct_sr")

# COMMAND ----------

# Données : on lit sans en-tête puis on retire les 3 lignes d'en-tête par leur contenu.
scores_raw = (spark.read
              .option("header", "false")
              .option("sep", ";")
              .option("inferSchema", "false")
              .csv(f"{RAW_PATH}/{SCORE_FILE}"))

header_markers = [line_sr_cat[0], line_sr_sub[0], line_header[0]]
scores_raw = scores_raw.filter(~F.col("_c0").isin(header_markers))
scores_raw = scores_raw.toDF(*line_header[: len(scores_raw.columns)])

bronze_scores_comp = add_audit(normalize_columns(scores_raw), SCORE_FILE)
bronze_scores_comp.printSchema()
write_bronze(bronze_scores_comp, "bronze_scores_competence")

# COMMAND ----------

# MAGIC %md ## 4. `df_couverture.csv` → `bronze_couverture`
# MAGIC Séparateur `,` et valeurs entre guillemets contenant des `""` échappés (ex. `alemtiez ""the excellence college""`).

# COMMAND ----------

couv_raw = (spark.read
            .option("header", "true")
            .option("sep", ",")
            .option("quote", '"')
            .option("escape", '"')
            .option("inferSchema", "false")
            .option("encoding", "UTF-8")
            .csv(f"{RAW_PATH}/df_couverture.csv"))

bronze_couv = add_audit(normalize_columns(couv_raw), "df_couverture.csv")
bronze_couv.printSchema()
write_bronze(bronze_couv, "bronze_couverture")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4b. Référentiels (créés par l'équipe, dossier `data/ref_*.csv`)
# MAGIC * `ref_ville_gouvernorat` : ville saisie → ville propre + gouvernorat. Le champ `Gouvernorat` du fichier de couverture
# MAGIC   est **non fiable** (ex. Ksar Hellal classée à Nabeul, Bir El Bey à Tozeur) : on dérive le gouvernorat de la ville.
# MAGIC * `ref_gouvernorat_region` : gouvernorat → région économique (7 régions) + coordonnées pour les cartes Power BI.
# MAGIC * `ref_alias_etablissement` : variantes d'orthographe d'un même établissement, proposées par similarité
# MAGIC   (rapidfuzz, même gouvernorat) puis **validées manuellement**.

# COMMAND ----------

for ref in ["ref_ville_gouvernorat", "ref_gouvernorat_region", "ref_alias_etablissement"]:
    df_ref = (spark.read.option("header", "true").option("sep", ",").option("quote", '"').option("escape", '"')
              .option("inferSchema", "false").option("encoding", "UTF-8")
              .csv(f"{RAW_PATH}/{ref}.csv"))
    write_bronze(add_audit(normalize_columns(df_ref), f"{ref}.csv"), f"bronze_{ref}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Contrôles de cohérence (réconciliation source ↔ bronze)
# MAGIC Attendu : 72 224 lignes (scores_task), 6 902 (scores_competence), 9 (mapping), 196 (couverture).

# COMMAND ----------

expected = {
    "bronze_scores_task": 72224,
    "bronze_scores_competence": 6902,
    "bronze_mapping_ct_sr": 9,
    "bronze_couverture": 196,
    "bronze_ref_ville_gouvernorat": 65,
    "bronze_ref_gouvernorat_region": 24,
    "bronze_ref_alias_etablissement": 16,
}
for t, exp in expected.items():
    n = spark.table(t).count()
    print(f"{'OK ' if n == exp else 'KO '} {t}: {n} (attendu {exp})")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Premier coup d'œil aux anomalies (traitées en Silver)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- IDs abîmés par Excel (notation scientifique)
# MAGIC SELECT 'scores_task' AS t, count(*) AS nb_lignes_id_scientifique
# MAGIC FROM bronze_scores_task WHERE id_candidat LIKE '%E+%'
# MAGIC UNION ALL
# MAGIC SELECT 'scores_competence', count(*) FROM bronze_scores_competence WHERE id_candidat LIKE '%E+%';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT pays, count(*) FROM bronze_scores_task GROUP BY pays
# MAGIC UNION ALL SELECT concat('couv: ', pays), count(*) FROM bronze_couverture GROUP BY pays;
