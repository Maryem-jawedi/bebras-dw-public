# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02b - Silver : connectivité des établissements  *(@Maryem-jawedi)*
# MAGIC
# MAGIC **Entrée** : `bronze_couverture` (196 lignes, tout en string)
# MAGIC **Sortie** : `silver_couverture` (1 ligne = établissement × année, valeurs propres + `etat_connectivite`)
# MAGIC
# MAGIC Règle métier du sujet (section 5) :
# MAGIC * si l'établissement est **connecté** → `Bonne`
# MAGIC * sinon si la couverture réseau est **4G** → `Bonne`
# MAGIC * sinon → `Mauvaise`
# MAGIC
# MAGIC Remplacer chaque `TODO`. Les fonctions utiles : `F.trim`, `F.lower`, `F.initcap`, `F.when(...).otherwise(...)`,
# MAGIC `F.regexp_replace`, `F.col(...).contains(...)`, `F.coalesce`.
# MAGIC Doc : https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "bebras"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

from pyspark.sql import functions as F
from pyspark.sql import types as T
import unicodedata, re

df = spark.table("bronze_couverture")
display(df)

# COMMAND ----------

# MAGIC %md ## 1. Fonction de normalisation de texte (fournie)
# MAGIC Une UDF Python : simple à écrire, mais plus lente qu'une fonction native Spark. Ici 196 lignes, aucun souci.
# MAGIC *Question à se poser : pourquoi éviter les UDF sur 72 000 lignes ?*

# COMMAND ----------

@F.udf(T.StringType())
def norm_txt(s):
    """' Béja  ' -> 'beja' ; garde lettres, chiffres, espaces simples."""
    if s is None:
        return None
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"[^0-9a-z' ]+", " ", s)
    return re.sub(r"\s+", " ", s).strip() or None

# COMMAND ----------

# MAGIC %md ## 2. Nettoyage colonne par colonne

# COMMAND ----------

clean = (df
    # Clé normalisée pour les jointures
    .withColumn("nom_etab_cle", norm_txt("etablissement"))

    # TODO 1 : gouvernorat
    .withColumn("gouv_norm", norm_txt("gouvernorat"))
    .withColumn(
        "gouv_norm",
        F.when(F.col("gouv_norm") == "mnastir", "monastir")
         .when(F.col("gouv_norm") == "mednine", "medenine")
         .otherwise(F.col("gouv_norm"))
    )
    .withColumn("gouvernorat", F.initcap("gouv_norm"))
    .drop("gouv_norm")

    # TODO 2 : pays
    .withColumn("pays_norm", norm_txt("pays"))
    .withColumn(
        "pays",
        F.when(
            F.col("pays_norm").isin("tunis", "tunise", "tunisie"),
            "Tunisie"
        ).otherwise(F.initcap("pays_norm"))
    )
    .drop("pays_norm")

    # TODO 3 : année
    .withColumn("annee", F.col("year").cast("int"))

    # TODO 4 : zone
    .withColumn("zone_norm", norm_txt("qualification"))
    .withColumn(
        "zone",
        F.when(F.col("zone_norm").contains("rural"), "Rurale")
         .when(F.col("zone_norm").contains("urbain"), "Urbaine")
         .otherwise("Inconnue")
    )
    .drop("zone_norm")

    # TODO 5 : connexion
    .withColumn("connexion_norm", norm_txt("connexion_de_l_etablissement"))
    .withColumn(
        "connexion",
        F.when(F.col("connexion_norm").contains("non connect"), "Non connecté")
         .when(F.col("connexion_norm").contains("connect"), "Connecté")
         .otherwise("Inconnu")
    )
    .drop("connexion_norm")

    # TODO 6 : meilleure couverture
    .withColumn("couverture_norm", norm_txt("couverture_d_internet"))
    .withColumn(
        "meilleure_couverture",
        F.when(F.col("couverture_norm").contains("4g"), "4G")
         .when(F.col("couverture_norm").contains("3g"), "3G")
         .when(
             F.col("couverture_norm").contains("2g") |
             F.col("couverture_norm").contains("edge"),
             "2G"
         )
         .when(F.col("couverture_norm").contains("zone blanche"), "Zone blanche")
         .otherwise("Inconnue")
    )
    .drop("couverture_norm")
)

# COMMAND ----------

# MAGIC %md ## 3. Règle métier : état de connectivité

# COMMAND ----------

# TODO 7 : appliquer la règle du sujet
clean = clean.withColumn(
    "etat_connectivite",
    F.when(
        (F.col("connexion") == "Connecté") |
        (F.col("meilleure_couverture") == "4G"),
        "Bonne"
    ).otherwise("Mauvaise")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3b. Doublons
# MAGIC Le fichier contient des établissements saisis **deux fois la même année** avec une orthographe à peine différente
# MAGIC (ex. `E.P Ksar Hellal` / `E P Ksar Hellal`). Après normalisation ils ont la même `nom_etab_cle`.
# MAGIC
# MAGIC TODO 8 :
# MAGIC 1. Afficher les groupes `(nom_etab_cle, gouvernorat, annee)` qui ont plus d'une ligne.
# MAGIC 2. Les observer : vrais doublons (mêmes valeurs) ou deux écoles différentes ?
# MAGIC 3. Garder une seule ligne par groupe (indice : `Window` + `row_number()`, en préférant la ligne
# MAGIC    dont la couverture n'est pas nulle). Noter le nombre de lignes supprimées : c'est une règle qualité à documenter.

# COMMAND ----------

# Dédoublonnage : une seule ligne par établissement et par année
from pyspark.sql.window import Window

clean_base = clean   # était défini dans une cellule supprimée : le notebook plantait sur un cluster neuf

window_dedup = Window.partitionBy(
    "nom_etab_cle",
    "annee"
).orderBy(
    # Priorité à la meilleure couverture
    F.when(F.col("meilleure_couverture") == "4G", 1)
     .when(F.col("meilleure_couverture") == "3G", 2)
     .when(F.col("meilleure_couverture") == "2G", 3)
     .when(F.col("meilleure_couverture") == "Zone blanche", 4)
     .otherwise(5),

    # Puis priorité à l'état de connectivité
    F.when(F.col("etat_connectivite") == "Bonne", 1)
     .otherwise(2),

    # Départage déterministe
    F.col("gouvernorat").asc(),
    F.col("region_etablissement").asc()
)

clean_dedup = (
    clean_base
    .withColumn("rn", F.row_number().over(window_dedup))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# COMMAND ----------

display(
    clean_base
    .filter(
        (F.col("nom_etab_cle") == "e p ksar hellal") &
        (F.col("gouvernorat") == "Nabeul") &
        (F.col("annee") == 2017)
    )
    .select(
        "etablissement",
        "region_etablissement",
        "gouvernorat",
        "year",
        "qualification",
        "connexion_de_l_etablissement",
        "couverture_d_internet"
    )
)

# COMMAND ----------

silver = clean_dedup.select(
    "nom_etab_cle",
    F.col("etablissement").alias("etablissement_source"),
    F.col("region_etablissement").alias("ville_source"),
    "gouvernorat",
    "pays",
    "annee",
    "zone",
    "connexion",
    F.col("couverture_d_internet").alias("couverture_source"),
    "meilleure_couverture",
    "etat_connectivite"
)

display(silver)

# COMMAND ----------

# MAGIC %md ## 5. Contrôles qualité (doivent tous afficher OK)

# COMMAND ----------

nb_bronze = df.count()
nb_silver = silver.count()

checks = {
    "Bronze contient exactement 196 lignes": nb_bronze == 196,
    "Silver contient 194 lignes après dédoublonnage": nb_silver == 194,
    "etat_connectivite jamais nul": (
        silver.filter(F.col("etat_connectivite").isNull()).count() == 0
    ),
    "etat dans (Bonne, Mauvaise)": (
        silver.filter(
            ~F.col("etat_connectivite").isin("Bonne", "Mauvaise")
        ).count() == 0
    ),
    "pays = Tunisie partout": (
        silver.filter(F.col("pays") != "Tunisie").count() == 0
    ),
    "pas de doublon (nom_etab_cle, annee)": (
        silver.groupBy("nom_etab_cle", "annee")
        .count()
        .filter(F.col("count") > 1)
        .count() == 0
    )
}
for regle, ok in checks.items():
    print("OK " if ok else "KO ", regle)
assert all(checks.values()), "au moins un contrôle qualité est KO"

# COMMAND ----------

(silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.{SCHEMA}.silver_couverture"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT etat_connectivite, connexion, meilleure_couverture, count(*) AS nb
# MAGIC FROM silver_couverture GROUP BY ALL ORDER BY nb DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_etablissements
# MAGIC FROM silver_couverture;