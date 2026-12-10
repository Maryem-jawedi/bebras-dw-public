# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 06 - Extension 2 : segmentation des établissements (K-Means)  *(@Maryem-jawedi)*
# MAGIC
# MAGIC **Objectif (sujet, §8.2)** : regrouper les établissements ayant des profils similaires en termes de
# MAGIC **performances** et de **connectivité**, pour proposer des actions par groupe plutôt qu'au cas par cas.
# MAGIC
# MAGIC **Entrée** : `gold_profil_etablissement` (notebook 05) — 1 ligne par établissement ayant des scores.
# MAGIC **Sortie** : `gold_cluster_etablissement` (`etablissement_sk`, `cluster`, `libelle_cluster`) → reliée à `dim_etablissement` dans Power BI.
# MAGIC
# MAGIC Démarche ML classique : **choisir les variables → standardiser → choisir k → entraîner → interpréter**.
# MAGIC Doc : https://spark.apache.org/docs/latest/ml-clustering.html#k-means
# MAGIC
# MAGIC ⚠️ Free Edition = compute *serverless* : pas de `.cache()`. Si `pyspark.ml` refuse de s'exécuter,
# MAGIC plan B accepté : ~90 établissements tiennent en mémoire → `pdf = data.toPandas()` puis
# MAGIC `sklearn.preprocessing.StandardScaler` + `sklearn.cluster.KMeans` + `sklearn.metrics.silhouette_score`
# MAGIC (même démarche, et c'est un bon point à expliquer au jury : Spark n'est pas utile pour 90 lignes).

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "bebras"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

profil = spark.table("gold_profil_etablissement")
display(profil)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Choix des établissements et des variables
# MAGIC * Ne garder que les établissements **fiables** (`effectif_fiable = true`) : une école avec 1 équipe fausserait les groupes.
# MAGIC * Variables candidates : `taux_reussite`, `indice_ct`, `coef_variation_ct`, `pct_exercices_echoues`,
# MAGIC   les `sr_*`, et la connectivité (à convertir en nombre : `Bonne` → 1, `Mauvaise` → 0, autre → 0.5).
# MAGIC
# MAGIC *Question* : faut-il mettre les 9 colonnes `ct_*` ? (indice : elles sont très corrélées entre elles —
# MAGIC que se passe-t-il pour le poids relatif de la connectivité ?)

# COMMAND ----------

# TODO 1 : garder uniquement les établissements fiables
data = profil.filter(
    F.col("effectif_fiable") == True
)

# Transformer la connectivité en variable numérique
data = data.withColumn(
    "connectivite_num",
    F.when(F.col("etat_connectivite") == "Bonne", 1.0)
     .when(F.col("etat_connectivite") == "Mauvaise", 0.0)
     .otherwise(0.5)
)

# TODO 2 : sélectionner les variables du clustering
FEATURES = [
    "taux_reussite",
    "indice_ct",
    "indice_sr",
    "pct_exercices_echoues",
    "coef_variation_ct",
    "connectivite_num"
]

print("Nombre d'établissements :", data.count())
print("Variables sélectionnées :", FEATURES)

display(data.select("etablissement_sk", *FEATURES).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Standardisation
# MAGIC K-Means utilise des distances : une variable à grande échelle (ex. score sur 400) écraserait une variable
# MAGIC entre 0 et 1. `StandardScaler(withMean=True, withStd=True)` ramène chaque variable à moyenne 0, écart-type 1.

# COMMAND ----------

# Assembler les variables dans un vecteur
assembler = VectorAssembler(
    inputCols=FEATURES,
    outputCol="features_raw",
    handleInvalid="skip"
)

assembled = assembler.transform(data)

# Standardiser les variables
scaler = StandardScaler(
    inputCol="features_raw",
    outputCol="features",
    withMean=True,
    withStd=True
)

scaler_model = scaler.fit(assembled)

scaled = scaler_model.transform(assembled)

print("Nombre de lignes après standardisation :", scaled.count())

display(scaled.select("etablissement_sk", "features_raw", "features").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Choix de k (score de silhouette, entre -1 et 1 : plus c'est haut, mieux les groupes sont séparés)

# COMMAND ----------

evaluator = ClusteringEvaluator(
    featuresCol="features",
    metricName="silhouette",
    predictionCol="cluster"   # même nom que dans KMeans(predictionCol=...), sinon colonne « prediction » introuvable
)

resultats = []

for k in range(2, 8):

    kmeans = KMeans(
        k=k,
        seed=42,
        featuresCol="features",
        predictionCol="cluster"
    )

    model = kmeans.fit(scaled)

    predictions = model.transform(scaled)

    silhouette = evaluator.evaluate(predictions)

    cout = model.summary.trainingCost

    resultats.append({
        "k": k,
        "silhouette": silhouette,
        "trainingCost": cout
    })

    print(
        f"K = {k} | "
        f"Silhouette = {silhouette:.4f} | "
        f"Training Cost = {cout:.4f}"
    )

# COMMAND ----------

resultats_df = spark.createDataFrame(resultats)

display(resultats_df.orderBy("k"))

# COMMAND ----------

# TODO 5 : choisir K (justifier : silhouette + interprétabilité, 3 à 5 groupes restent lisibles pour un décideur)
K = 3

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Entraînement final et interprétation
# MAGIC Afficher la **moyenne de chaque variable (non standardisée) par cluster** : c'est ce qui permet de nommer les groupes,
# MAGIC ex. « Performants et connectés », « Bonne connectivité mais faibles résultats », « Fragiles (faible perf + mauvaise connectivité) ».

# COMMAND ----------

# Entraînement du modèle final
kmeans_final = KMeans(
    k=K,
    seed=42,
    featuresCol="features",
    predictionCol="cluster"
)

model_final = kmeans_final.fit(scaled)

# Prédiction des clusters
clusters = model_final.transform(scaled)

print("Nombre d'établissements segmentés :", clusters.count())

# Répartition des établissements par cluster
display(
    clusters.groupBy("cluster")
    .count()
    .orderBy("cluster")
)

# COMMAND ----------

display(
    clusters.groupBy("cluster")
    .agg(
        *[
            F.avg(c).alias(f"moy_{c}")
            for c in FEATURES
            if c != "connectivite_num"
        ],
        F.avg("connectivite_num").alias("moy_connectivite")
    )
    .orderBy("cluster")
)

# COMMAND ----------

LIBELLES = {
    0: "Performance élevée - Bonne connectivité",
    1: "Performance intermédiaire - Connectivité faible",
    2: "Performance faible - Bonne connectivité"
}

clusters = clusters.withColumn(
    "libelle_cluster",
    F.when(F.col("cluster") == 0, LIBELLES[0])
     .when(F.col("cluster") == 1, LIBELLES[1])
     .when(F.col("cluster") == 2, LIBELLES[2])
     .otherwise("Non défini")
)

display(
    clusters.groupBy("cluster", "libelle_cluster")
    .count()
    .orderBy("cluster")
)

# COMMAND ----------

# TODO 8 : Sauvegarde des clusters dans une table Gold

resultat = clusters.select(
    "etablissement_sk",
    "cluster",
    "libelle_cluster"
)

(resultat.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.bebras.gold_cluster_etablissement")
)

print("Table gold_cluster_etablissement créée avec succès !")

# COMMAND ----------

cluster_gold = spark.table("workspace.bebras.gold_cluster_etablissement")

print("Nombre total de lignes :", cluster_gold.count())

display(
    cluster_gold.groupBy("cluster", "libelle_cluster")
    .count()
    .orderBy("cluster")
)