# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Gold : profils établissement / région + extensions 1 et 3  *(Amine Essid)*
# MAGIC
# MAGIC Tables agrégées (« data marts ») construites **à partir des faits** du notebook 04 :
# MAGIC | Table | Grain | Usage |
# MAGIC |---|---|---|
# MAGIC | `gold_profil_etablissement` | établissement ayant des scores | profils de compétences, déséquilibre, CT vs SR, entrée du clustering (06) |
# MAGIC | `gold_profil_region` | région × gouvernorat | régions « faible performance + faible infrastructure » |
# MAGIC | `gold_priorite_etablissement` | établissement | **Extension 3** : indice composite de priorité d'intervention |
# MAGIC
# MAGIC **Extension 1 (CT vs SR)** : les 9 compétences CT sont regroupées en 4 catégories de raisonnement scientifique
# MAGIC (`dim_competence.categorie_sr`). On compare, pour chaque établissement, son taux de maîtrise CT moyen
# MAGIC et son taux SR par catégorie → écart CT − SR et catégorie SR la plus faible.

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "bebras"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

from pyspark.sql import functions as F, Window

MIN_EQUIPES_FIABLE = 5   # en dessous, les moyennes d'un établissement sont trop instables pour être classées

def safe_div(num, den):
    """Databricks active le mode ANSI : une division par 0 lève une erreur au lieu de renvoyer NULL."""
    return F.when(den != 0, num / den)

def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name}: {spark.table(name).count()} lignes")

part = spark.table("fact_participation_equipe").filter("a_participe")
res = spark.table("fact_resultat_task")
comp = spark.table("fact_competence").join(spark.table("dim_competence"), "competence_sk")
etab = spark.table("dim_etablissement")

# COMMAND ----------

# MAGIC %md ## 1. Performance par établissement

# COMMAND ----------

perf = (part.groupBy("etablissement_sk").agg(
            F.count("*").alias("nb_equipes"),
            F.sum("nb_candidats").alias("nb_candidats"),
            F.avg("score_total").alias("score_moyen_equipe"))
        .join(res.groupBy("etablissement_sk").agg(
            safe_div(F.sum("score"), F.sum("score_max")).alias("taux_reussite"),
            F.avg("est_echec").alias("pct_exercices_echoues")), "etablissement_sk"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Profil de compétences CT (9 colonnes) et SR (4 catégories)
# MAGIC Taux de maîtrise = Σ points obtenus / Σ points possibles (et **non** la moyenne des taux : sinon un exercice
# MAGIC peu pondéré pèserait autant qu'un exercice fortement pondéré).

# COMMAND ----------

ct = (comp.groupBy("etablissement_sk", "competence_cle")
      .agg(safe_div(F.sum("points_obtenus"), F.sum("points_possibles")).alias("taux")))
ct_wide = ct.groupBy("etablissement_sk").pivot("competence_cle").agg(F.first("taux"))
ct_wide = ct_wide.select("etablissement_sk", *[F.col(c).alias(f"ct_{c}") for c in ct_wide.columns if c != "etablissement_sk"])

ct_stats = ct.groupBy("etablissement_sk").agg(
    F.avg("taux").alias("indice_ct"),
    F.stddev_pop("taux").alias("ecart_type_ct"),
    F.min("taux").alias("taux_ct_min"))
w_min = Window.partitionBy("etablissement_sk").orderBy("taux")
ct_faible = (ct.join(spark.table("dim_competence").select("competence_cle", "competence"), "competence_cle")
             .withColumn("rn", F.row_number().over(w_min)).filter("rn = 1")
             .select("etablissement_sk", F.col("competence").alias("competence_la_plus_faible")))

sr = (comp.groupBy("etablissement_sk", "categorie_sr")
      .agg(safe_div(F.sum("points_obtenus"), F.sum("points_possibles")).alias("taux")))
sr_wide = sr.groupBy("etablissement_sk").pivot("categorie_sr").agg(F.first("taux"))
sr_wide = sr_wide.select("etablissement_sk", *[
    F.col(f"`{c}`").alias("sr_" + c.lower().replace("-", "_").replace(" ", "_"))
    for c in sr_wide.columns if c != "etablissement_sk"])
sr_stats = sr.groupBy("etablissement_sk").agg(F.avg("taux").alias("indice_sr"))
sr_faible = (sr.withColumn("rn", F.row_number().over(Window.partitionBy("etablissement_sk").orderBy("taux")))
             .filter("rn = 1").select("etablissement_sk", F.col("categorie_sr").alias("categorie_sr_la_plus_faible")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `gold_profil_etablissement`
# MAGIC **Profil déséquilibré** (besoin de l'expert pédagogique) : coefficient de variation des 9 taux CT
# MAGIC (écart-type / moyenne) dans le quartile supérieur des établissements.

# COMMAND ----------

profil = (perf.join(ct_stats, "etablissement_sk").join(ct_faible, "etablissement_sk")
          .join(sr_stats, "etablissement_sk").join(sr_faible, "etablissement_sk")
          .join(ct_wide, "etablissement_sk").join(sr_wide, "etablissement_sk")
          .join(etab.select("etablissement_sk", "nom_etablissement", "type_etablissement", "gouvernorat", "region",
                            "zone", "etat_connectivite", "meilleure_couverture", "connexion"), "etablissement_sk")
          .withColumn("coef_variation_ct", safe_div(F.col("ecart_type_ct"), F.col("indice_ct")))
          .withColumn("ecart_ct_sr", F.col("indice_ct") - F.col("indice_sr"))
          .withColumn("effectif_fiable", F.col("nb_equipes") >= MIN_EQUIPES_FIABLE))

seuil_cv = profil.filter("effectif_fiable").approxQuantile("coef_variation_ct", [0.75], 0.001)[0]
profil = profil.withColumn("profil_desequilibre", F.col("effectif_fiable") & (F.col("coef_variation_ct") >= seuil_cv))
print(f"seuil de déséquilibre (Q3 du coefficient de variation) = {seuil_cv:.3f}")
save(profil, "gold_profil_etablissement")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Extension 3 : indice de priorité d'intervention
# MAGIC Indice composite ∈ [0, 1] (1 = le plus prioritaire), après normalisation min-max entre établissements fiables :
# MAGIC
# MAGIC `priorite = 0.5 × (1 − taux_reussite_norm) + 0.3 × (1 − taux_ct_min_norm) + 0.2 × connectivite_mauvaise`
# MAGIC
# MAGIC * **50 % performance** : le besoin premier du responsable national.
# MAGIC * **30 % compétence la plus faible** : cible l'intervention pédagogique (plutôt que la moyenne qui masque les lacunes).
# MAGIC * **20 % connectivité** : levier du responsable numérique ; « Non renseigné » compte pour 0.5 (incertitude).
# MAGIC
# MAGIC Classes : **Haute** (top 20 %), **Moyenne** (20-50 %), **Faible**. Établissements à faible effectif : non classés.
# MAGIC Les poids sont un **choix explicite** à discuter avec les décideurs (analyse de sensibilité possible dans Power BI).

# COMMAND ----------

W_PERF, W_COMP, W_CONN = 0.5, 0.3, 0.2
fiables = profil.filter("effectif_fiable")
bornes = fiables.agg(F.min("taux_reussite").alias("p_min"), F.max("taux_reussite").alias("p_max"),
                     F.min("taux_ct_min").alias("c_min"), F.max("taux_ct_min").alias("c_max")).first()

def norm(col, lo, hi):
    return (F.col(col) - F.lit(lo)) / F.lit(hi - lo)

prio = (profil
        .withColumn("perf_norm", norm("taux_reussite", bornes.p_min, bornes.p_max))
        .withColumn("comp_norm", norm("taux_ct_min", bornes.c_min, bornes.c_max))
        .withColumn("conn_mauvaise", F.when(F.col("etat_connectivite") == "Mauvaise", 1.0)
                                      .when(F.col("etat_connectivite") == "Bonne", 0.0).otherwise(0.5))
        .withColumn("indice_priorite", F.when(F.col("effectif_fiable"),
                    W_PERF * (1 - F.col("perf_norm")) + W_COMP * (1 - F.col("comp_norm"))
                    + W_CONN * F.col("conn_mauvaise"))))
w_rank = Window.orderBy(F.col("indice_priorite").desc())
classes = (prio.filter("effectif_fiable")
           .withColumn("rang_priorite", F.row_number().over(w_rank))
           .withColumn("pct_rang", F.percent_rank().over(w_rank))
           .select("etablissement_sk", "rang_priorite", "pct_rang"))
prio = (prio.join(classes, "etablissement_sk", "left")
        .withColumn("classe_priorite", F.when(~F.col("effectif_fiable"), "Non classé (faible effectif)")
                                        .when(F.col("pct_rang") < 0.2, "1 - Haute")
                                        .when(F.col("pct_rang") < 0.5, "2 - Moyenne").otherwise("3 - Faible"))
        .select("etablissement_sk", "nom_etablissement", "gouvernorat", "region", "nb_equipes",
                "taux_reussite", "taux_ct_min", "competence_la_plus_faible", "etat_connectivite",
                F.round("indice_priorite", 4).alias("indice_priorite"), "rang_priorite", "classe_priorite"))
save(prio, "gold_priorite_etablissement")
display(prio.orderBy(F.col("rang_priorite").asc_nulls_last()).limit(15))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. `gold_profil_region` : performance × infrastructure
# MAGIC Quadrant : une région est **« faible performance »** si son score moyen est sous la moyenne nationale, et
# MAGIC **« faible infrastructure »** si sa part d'établissements à bonne connectivité est sous la moyenne nationale.

# COMMAND ----------

reg_perf = (part.join(etab.select("etablissement_sk", "region", "gouvernorat"), "etablissement_sk")
            .groupBy("region", "gouvernorat").agg(
                F.count("*").alias("nb_equipes"), F.sum("nb_candidats").alias("nb_candidats"),
                F.avg("score_total").alias("score_moyen_equipe")))
reg_conn = (etab.filter("a_connectivite").groupBy("region", "gouvernorat").agg(
                F.count("*").alias("nb_etab_releves"),
                F.avg((F.col("etat_connectivite") == "Bonne").cast("int")).alias("pct_bonne_connectivite"),
                F.avg((F.col("meilleure_couverture") == "4G").cast("int")).alias("pct_4g")))
reg = reg_perf.join(reg_conn, ["region", "gouvernorat"], "full")
nat_score = part.agg(F.avg("score_total")).first()[0]
nat_conn = etab.filter("a_connectivite").agg(F.avg((F.col("etat_connectivite") == "Bonne").cast("int"))).first()[0]
reg = (reg.withColumn("effectif_fiable", F.coalesce(F.col("nb_equipes"), F.lit(0)) >= 10)  # Kasserine : 1 équipe !
          .withColumn("faible_performance", F.col("score_moyen_equipe") < nat_score)
          .withColumn("faible_infrastructure", F.col("pct_bonne_connectivite") < nat_conn)
          .withColumn("quadrant", F.when(F.col("score_moyen_equipe").isNull() | F.col("pct_bonne_connectivite").isNull(),
                                         "Données incomplètes")
                      .when(F.col("faible_performance") & F.col("faible_infrastructure"), "Faible perf + faible infra")
                      .when(F.col("faible_performance"), "Faible perf, bonne infra")
                      .when(F.col("faible_infrastructure"), "Bonne perf, faible infra")
                      .otherwise("Bonne perf + bonne infra")))
print(f"moyenne nationale : score {nat_score:.1f}, bonne connectivité {100*nat_conn:.1f} %")
save(reg, "gold_profil_region")
display(reg.orderBy("quadrant", "score_moyen_equipe"))
