# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver : référentiel unique des établissements  *(Amine Essid)*
# MAGIC
# MAGIC **Problème** : un même établissement est écrit différemment selon la source (et parfois dans la même source) :
# MAGIC `Lycee Menzel Jemil` / `lycee menzel jmil`, `College Pilote Sfax` / `college pilote de sfax`…
# MAGIC Sans rapprochement, Power BI ne pourrait pas croiser performances et connectivité.
# MAGIC
# MAGIC **Démarche (entity resolution)**
# MAGIC 1. **Clé normalisée** : minuscules, sans accents ni ponctuation, espaces simples.
# MAGIC 2. **Table d'alias** (`ref_alias_etablissement`) : variantes proposées par similarité de texte
# MAGIC    (rapidfuzz ≥ 85, *même gouvernorat*) puis **validées à la main** — les faux positifs
# MAGIC    (`college pilote` ≠ `lycee pilote`) sont écartés.
# MAGIC 3. **Gouvernorat dérivé de la ville** via `ref_ville_gouvernorat` : le champ `Gouvernorat` de la source
# MAGIC    de couverture est faux pour plusieurs villes (Ksar Hellal → Nabeul, Bir El Bey → Tozeur…).
# MAGIC 4. **Identifiant naturel** `etab_nk = clé canonique | gouvernorat` (deux écoles homonymes dans deux gouvernorats restent distinctes).
# MAGIC
# MAGIC **Entrées** : `silver_equipe` (02a), `silver_couverture` (02b), référentiels bronze.
# MAGIC **Sorties** : `silver_etablissement` (1 ligne / établissement), `silver_connectivite_etab` (établissement × année).

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "bebras"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

import re
import unicodedata
from pyspark.sql import functions as F, types as T, Window

DQ = []
def dq(regle, table, ok, valeur, detail=""):
    DQ.append((regle, table, "OK" if ok else "KO", str(valeur), detail))
    print(f"{'OK ' if ok else 'KO '} [{table}] {regle} -> {valeur} {detail}")

def _cle(s):
    if s is None:
        return None
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"[^0-9a-z' ]+", " ", s)
    return re.sub(r"\s+", " ", s).strip() or None

cle = F.udf(_cle, T.StringType())   # UDF appliquée sur des listes DISTINCTES (≈ 300 noms), pas sur 72 000 lignes

# COMMAND ----------

# MAGIC %md ## 1. Référentiels

# COMMAND ----------

ref_ville = (spark.table("bronze_ref_ville_gouvernorat")
             .select(cle("ville_source").alias("ville_cle"), "ville", "gouvernorat")
             .dropDuplicates(["ville_cle"]))
ref_region = spark.table("bronze_ref_gouvernorat_region").select(
    "gouvernorat", "region",
    F.col("latitude").cast("double").alias("latitude"), F.col("longitude").cast("double").alias("longitude"))
alias = spark.table("bronze_ref_alias_etablissement").select(
    F.col("alias_cle"), F.col("canonique_cle"))

def resoudre(df, nom_col, ville_col):
    """Ajoute nom_cle, canonique_cle, ville, gouvernorat, etab_nk."""
    return (df
        .withColumn("nom_cle", cle(nom_col))
        .withColumn("ville_cle", cle(ville_col))
        .join(alias, F.col("nom_cle") == F.col("alias_cle"), "left")
        .withColumn("canonique_cle", F.coalesce("canonique_cle", "nom_cle")).drop("alias_cle")
        .join(ref_ville, "ville_cle", "left")
        .withColumn("etab_nk", F.concat_ws(" | ", "canonique_cle", cle("gouvernorat"))))

# COMMAND ----------

# MAGIC %md ## 2. Établissements vus dans les scores

# COMMAND ----------

etab_scores_src = (spark.table("silver_equipe")
                   .groupBy("etablissement", "ville_source")
                   .agg(F.first("code_postal", ignorenulls=True).alias("code_postal"),
                        F.count("*").alias("nb_equipes")))
etab_scores = resoudre(etab_scores_src, "etablissement", "ville_source")  # pas de .cache() (serverless)
dq("toutes les villes des scores ont un gouvernorat", "ref_ville_gouvernorat",
   etab_scores.filter(F.col("gouvernorat").isNull()).count() == 0,
   [r[0] for r in etab_scores.filter(F.col("gouvernorat").isNull()).select("ville_source").collect()])
print(etab_scores_src.count(), "libellés source ->", etab_scores.select("etab_nk").distinct().count(), "établissements")

# Validation des fusions : les libellés regroupés sous un même établissement doivent partager le même code postal
cp_conflits = (etab_scores.groupBy("etab_nk").agg(F.countDistinct("code_postal").alias("n_cp"),
                                                   F.count("*").alias("n_libelles"))
               .filter("n_libelles > 1"))
dq("libellés fusionnés = même code postal", "silver_map_etab_scores",
   cp_conflits.filter("n_cp > 1").count() == 0,
   f"{cp_conflits.count()} fusions, {cp_conflits.filter('n_cp > 1').count()} conflit(s) de code postal")

# Table de passage (libellé source -> etab_nk) utilisée par le Gold pour rattacher les équipes
(etab_scores.select("etablissement", "ville_source", "etab_nk")
 .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_map_etab_scores"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Connectivité (établissement × année)
# MAGIC Après résolution, plusieurs lignes peuvent viser le même établissement **la même année** (doublons de saisie).
# MAGIC Règle : on garde la ligne la plus renseignée (connexion connue, couverture connue), puis la meilleure couverture.
# MAGIC Les conflits (valeurs différentes pour le même établissement et la même année) sont comptés dans le journal qualité.

# COMMAND ----------

couv = resoudre(spark.table("silver_couverture").withColumnRenamed("gouvernorat", "gouvernorat_source"),
               "etablissement_source", "ville_source")
dq("toutes les villes de couverture ont un gouvernorat", "ref_ville_gouvernorat",
   couv.filter(F.col("gouvernorat").isNull()).count() == 0,
   [r[0] for r in couv.filter(F.col("gouvernorat").isNull()).select("ville_source").distinct().collect()])
n_gouv_faux = couv.filter(cle("gouvernorat") != cle("gouvernorat_source")).count()
dq("gouvernorat source corrigé par la ville", "silver_connectivite_etab", True, n_gouv_faux,
   "lignes où le gouvernorat saisi contredit la ville")
display(couv.filter(cle("gouvernorat") != cle("gouvernorat_source"))
        .select("etablissement_source", "ville_source", "gouvernorat_source", "gouvernorat"))

rang_couv = F.when(F.col("meilleure_couverture") == "4G", 1).when(F.col("meilleure_couverture") == "3G", 2) \
             .when(F.col("meilleure_couverture") == "2G", 3).when(F.col("meilleure_couverture") == "Zone blanche", 4) \
             .otherwise(5)
w = Window.partitionBy("etab_nk", "annee").orderBy(
    (F.col("connexion") == "Inconnu").asc(), (F.col("meilleure_couverture") == "Inconnue").asc(), rang_couv.asc(),
    F.col("etablissement_source"))
grp = couv.groupBy("etab_nk", "annee").agg(
    F.count("*").alias("nb_lignes_source"),
    F.countDistinct("meilleure_couverture", "connexion").alias("nb_variantes"))
connect = (couv.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
           .join(grp, ["etab_nk", "annee"])
           .select("etab_nk", "annee", "etablissement_source", "zone", "connexion", "couverture_source",
                   "meilleure_couverture", "etat_connectivite", "nb_lignes_source"))

dq("doublons établissement × année fusionnés", "silver_connectivite_etab", True,
   couv.count() - connect.count(), f"{couv.count()} lignes -> {connect.count()}")
dq("conflits de valeurs entre doublons", "silver_connectivite_etab", grp.filter("nb_variantes > 1").count() <= 5,
   grp.filter("nb_variantes > 1").count(), "ligne la plus renseignée conservée")
multi_annee = connect.groupBy("etab_nk").agg(F.countDistinct("annee").alias("n")).filter("n > 1")
dq("établissements suivis sur 2016 ET 2017", "silver_connectivite_etab", True, multi_annee.count(),
   "base de la comparaison temporelle de connectivité")
connect.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_connectivite_etab")
connect = spark.table("silver_connectivite_etab")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Référentiel unique `silver_etablissement`
# MAGIC Union des établissements des deux sources. Attributs de connectivité = **dernière année connue** (SCD type 1) ;
# MAGIC l'historique complet reste dans `silver_connectivite_etab` / `fact_connectivite`.

# COMMAND ----------

# Plusieurs libellés fusionnés → on garde celui du plus grand nombre d'équipes (puis ordre alphabétique).
# F.first() n'est PAS déterministe : le libellé retenu changeait d'une exécution / machine à l'autre.
# max(struct(...)) compare champ par champ → résultat stable.
dominant_s = F.max(F.struct("nb_equipes", "etablissement", "ville", "gouvernorat"))
from_scores = (etab_scores.groupBy("etab_nk").agg(
                    dominant_s.alias("d"),
                    F.max("code_postal").alias("code_postal"),
                    F.sum("nb_equipes").alias("nb_equipes"))
               .select("etab_nk", F.col("d.etablissement").alias("nom_scores"), F.col("d.ville").alias("ville_s"),
                       F.col("d.gouvernorat").alias("gouv_s"), "code_postal", "nb_equipes"))
from_couv = (couv.groupBy("etab_nk").agg(
                    F.min(F.struct("etablissement_source", "ville", "gouvernorat")).alias("d"))
             .select("etab_nk", F.col("d.etablissement_source").alias("nom_couv"),
                     F.col("d.ville").alias("ville_c"), F.col("d.gouvernorat").alias("gouv_c")))
w_last = Window.partitionBy("etab_nk").orderBy(F.col("annee").desc())
dernier = (connect.withColumn("rn", F.row_number().over(w_last)).filter("rn = 1")
           .select("etab_nk", F.col("annee").alias("annee_connectivite"), "zone", "connexion",
                   "meilleure_couverture", "etat_connectivite"))

etab = (from_scores.join(from_couv, "etab_nk", "full")
        .join(dernier, "etab_nk", "left")
        .withColumn("nom_etablissement", F.initcap(F.coalesce("nom_scores", "nom_couv")))
        .withColumn("ville", F.coalesce("ville_s", "ville_c"))
        .withColumn("gouvernorat", F.coalesce("gouv_s", "gouv_c"))
        .join(ref_region, "gouvernorat", "left")
        .withColumn("pays", F.lit("Tunisie"))
        .withColumn("type_etablissement",
                    F.when(cle("nom_etablissement").rlike(r"\blycee\b"), "Lycée")
                     .when(cle("nom_etablissement").rlike(r"\bcollege\b"), "Collège")
                     .when(cle("nom_etablissement").rlike(r"^(ecole primaire|e p |ep |ecole p )"), "École primaire")
                     .when(cle("nom_etablissement").rlike(r"preparatoire|prepatratoire"), "École préparatoire")
                     .otherwise("Autre / privé"))
        .withColumn("est_pilote", cle("nom_etablissement").contains("pilote"))
        .withColumn("a_scores", F.col("nom_scores").isNotNull())
        .withColumn("a_connectivite", F.col("annee_connectivite").isNotNull())
        .fillna({"zone": "Non renseignée", "connexion": "Non renseignée",
                 "meilleure_couverture": "Non renseignée", "etat_connectivite": "Non renseigné",
                 "nb_equipes": 0})
        .select("etab_nk", "nom_etablissement", "type_etablissement", "est_pilote", "ville", "gouvernorat", "region",
                "pays", "code_postal", "latitude", "longitude", "zone", "connexion", "meilleure_couverture",
                "etat_connectivite", "annee_connectivite", "a_scores", "a_connectivite", "nb_equipes"))

n_s = etab.filter("a_scores").count()
n_match = etab.filter("a_scores AND a_connectivite").count()
dq("établissements des scores rapprochés de la connectivité", "silver_etablissement", n_match / n_s >= 0.95,
   f"{n_match}/{n_s}", "non rapprochés = 'Non renseigné'")
dq("etab_nk unique", "silver_etablissement", etab.count() == etab.select("etab_nk").distinct().count(), etab.count())
dq("région renseignée partout", "silver_etablissement", etab.filter(F.col("region").isNull()).count() == 0, "0 attendu")
display(etab.filter("a_scores AND NOT a_connectivite"))
etab.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_etablissement")

# COMMAND ----------

dq_df = (spark.createDataFrame(DQ, "regle string, table_cible string, statut string, valeur string, detail string")
         .withColumn("notebook", F.lit("03_silver_etablissement"))
         .withColumn("controle_le", F.current_timestamp()))
dq_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dq_03")
display(dq_df)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT region, gouvernorat, count(*) AS nb_etab, sum(CAST(a_scores AS INT)) AS avec_scores,
# MAGIC        sum(CAST(a_connectivite AS INT)) AS avec_connectivite
# MAGIC FROM silver_etablissement GROUP BY ALL ORDER BY region, gouvernorat;
