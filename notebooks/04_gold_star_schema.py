# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold : Data Warehouse en constellation  *(Amine Essid)*
# MAGIC
# MAGIC **Pourquoi une constellation (plusieurs faits partageant des dimensions conformes) ?**
# MAGIC Les besoins se situent à **4 grains différents** ; tout mettre dans une seule table de faits obligerait à
# MAGIC répéter des mesures (ex. score total d'équipe répété sur chaque exercice → sommes fausses).
# MAGIC
# MAGIC | Fait | Grain | Mesures | Besoins couverts |
# MAGIC |---|---|---|---|
# MAGIC | `fact_participation_equipe` | 1 équipe | score total, nb candidats, nb exercices | Profil 1 : candidats, équipes, score moyen, distribution, top/flop |
# MAGIC | `fact_resultat_task` | équipe × exercice | score, score max, réussite totale, échec | Profil 3 : difficulté des exercices, par établissement/région |
# MAGIC | `fact_competence` | équipe × exercice × compétence | points obtenus, points possibles | Compétences CT + sous-compétences SR (via `dim_competence`) |
# MAGIC | `fact_connectivite` | établissement × année | connecté, 4G, bonne connectivité | Profil 4 + comparaison temporelle |
# MAGIC
# MAGIC Dimensions conformes : `dim_etablissement` (hiérarchie Pays › Région › Gouvernorat › Ville › Établissement),
# MAGIC `dim_annee`, `dim_equipe`, `dim_candidat`, `dim_task`, `dim_competence` (hiérarchie Catégorie SR › Sous-compétence SR › Compétence CT).
# MAGIC
# MAGIC **Clés de substitution** : `xxhash64(clé naturelle)` → déterministes (même valeur à chaque rechargement, pas de séquence à gérer).

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "bebras"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

from functools import reduce
from pyspark.sql import functions as F

ANNEE_SCORES = 2018   # sujet : « les scores des élèves relèvent de l'année 2018 »

DQ = []
def dq(regle, table, ok, valeur, detail=""):
    DQ.append((regle, table, "OK" if ok else "KO", str(valeur), detail))
    print(f"{'OK ' if ok else 'KO '} [{table}] {regle} -> {valeur} {detail}")

def sk(*cols):
    return F.xxhash64(*[F.col(c).cast("string") for c in cols])

def sql_safe(q):
    try:
        spark.sql(q)
    except Exception as e:  # contrainte déjà absente / présente : sans gravité
        print("  (ignoré)", q.split("\n")[0][:90], "->", str(e).split("\n")[0][:80])

def save(df, name, comment):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    sql_safe(f"COMMENT ON TABLE {name} IS '{comment}'")
    print(f"{name}: {spark.table(name).count()} lignes")

FACTS = ["fact_participation_equipe", "fact_resultat_task", "fact_competence", "fact_connectivite"]
# Les FK empêchent d'écraser une dimension : on les retire avant rechargement (re-créées en fin de notebook)
for f in FACTS:
    for d in ["etablissement", "annee", "equipe", "task", "competence"]:
        sql_safe(f"ALTER TABLE {f} DROP CONSTRAINT IF EXISTS fk_{f}_{d}")
for t in ["dim_candidat", "dim_equipe"]:
    sql_safe(f"ALTER TABLE {t} DROP CONSTRAINT IF EXISTS fk_{t}_etablissement")
    sql_safe(f"ALTER TABLE {t} DROP CONSTRAINT IF EXISTS fk_{t}_equipe")
for t in ["dim_annee", "dim_etablissement", "dim_equipe", "dim_candidat", "dim_task", "dim_competence"]:
    sql_safe(f"ALTER TABLE {t} DROP PRIMARY KEY IF EXISTS CASCADE")

# COMMAND ----------

# MAGIC %md ## 1. Dimensions

# COMMAND ----------

# dim_annee : années des campagnes (scores 2018, connectivité 2016-2017)
annees = [r[0] for r in spark.table("silver_connectivite_etab").select("annee").distinct().collect()] + [ANNEE_SCORES]
dim_annee = (spark.createDataFrame([(int(a),) for a in sorted(set(annees))], "annee int")
             .withColumn("annee_sk", F.col("annee"))
             .withColumn("libelle", F.concat(F.lit("Campagne "), F.col("annee")))
             .withColumn("a_scores", F.col("annee") == ANNEE_SCORES)
             .withColumn("a_connectivite", F.col("annee") != ANNEE_SCORES)
             .select("annee_sk", "annee", "libelle", "a_scores", "a_connectivite"))
save(dim_annee, "dim_annee", "Années des campagnes BEBRAS (scores 2018) et des relevés de connectivité")

# COMMAND ----------

dim_etab = (spark.table("silver_etablissement")
            .withColumn("etablissement_sk", sk("etab_nk"))
            .select("etablissement_sk", "etab_nk", "nom_etablissement", "type_etablissement", "est_pilote",
                    "ville", "gouvernorat", "region", "pays", "code_postal", "latitude", "longitude",
                    "zone", "connexion", "meilleure_couverture", "etat_connectivite", "annee_connectivite",
                    "a_scores", "a_connectivite"))
save(dim_etab, "dim_etablissement",
     "Etablissements (référentiel unifié scores + connectivité). Connectivité = dernière année connue (SCD1)")

# COMMAND ----------

map_etab = spark.table("silver_map_etab_scores")
equipe_src = (spark.table("silver_equipe")
              .join(map_etab, ["etablissement", "ville_source"], "left"))
dq("toutes les équipes rattachées à un établissement", "dim_equipe",
   equipe_src.filter(F.col("etab_nk").isNull()).count() == 0, "0 orpheline attendue")

dim_equipe = (equipe_src
              .withColumn("equipe_sk", sk("id_equipe"))
              .withColumn("etablissement_sk", sk("etab_nk"))
              .withColumn("taille_equipe", F.when(F.col("nombre_membres") == 1, "Individuel").otherwise("Binôme"))
              .select("equipe_sk", "id_equipe", "num_equipe", "nombre_membres", "taille_equipe",
                      "etablissement_sk", "a_participe", "id_tronque",
                      (F.col("ecart_total") != 0).alias("ecart_total_signale")))
save(dim_equipe, "dim_equipe", "Equipes (1 ou 2 candidats). id_tronque = ID abîmé par Excel, sans collision")

# COMMAND ----------

dim_candidat = (spark.table("silver_candidat").join(equipe_src.select("id_equipe", "etab_nk"), "id_equipe")
                .withColumn("candidat_sk", sk("id_candidat"))
                .withColumn("equipe_sk", sk("id_equipe"))
                .withColumn("etablissement_sk", sk("etab_nk"))
                .select("candidat_sk", "id_candidat", "equipe_sk", "etablissement_sk", "a_participe", "id_tronque"))
save(dim_candidat, "dim_candidat", "Candidats. Aucune donnée personnelle (identifiant technique uniquement)")

# COMMAND ----------

dim_task = (spark.table("silver_task")
            .withColumn("task_sk", sk("task"))
            .select("task_sk", F.col("task").alias("exercice"), "score_max_reference", "score_max_observe",
                    "nb_competences", "a_competences"))
save(dim_task, "dim_task", "Exercices BEBRAS/CASTOR 2018. Barème max 40 points")

dim_competence = (spark.table("silver_competence")
                  .withColumn("competence_sk", sk("competence_cle"))
                  .select("competence_sk", "competence_cle", "competence", "categorie_sr", "sous_competence_sr",
                          "ordre"))
save(dim_competence, "dim_competence",
     "Compétences de pensée informatique (CT) et leur rattachement au raisonnement scientifique (SR)")

# COMMAND ----------

# MAGIC %md ## 2. Faits

# COMMAND ----------

fact_part = (spark.table("silver_equipe")
             .join(map_etab, ["etablissement", "ville_source"])
             .select(sk("id_equipe").alias("equipe_sk"), sk("etab_nk").alias("etablissement_sk"),
                     F.lit(ANNEE_SCORES).alias("annee_sk"),
                     F.col("score_total_officiel").alias("score_total"),
                     "score_total_calcule", "nb_tasks", "nb_candidats",
                     F.when(F.col("score_total_officiel") < 100, "0-99")
                      .when(F.col("score_total_officiel") < 200, "100-199")
                      .when(F.col("score_total_officiel") < 300, "200-299")
                      .when(F.col("score_total_officiel") < 400, "300-399")
                      .when(F.col("score_total_officiel").isNotNull(), "400+").alias("tranche_score"),
                     "a_participe")
             .withColumn("score_max_possible", F.col("nb_tasks") * F.lit(40.0)))
save(fact_part, "fact_participation_equipe",
     "Grain : 1 équipe. score_total = total officiel ; équipes sans réponse gardées (a_participe = false)")

# COMMAND ----------

equipe_etab = fact_part.select("equipe_sk", "etablissement_sk")
fact_res = (spark.table("silver_resultat_task")
            .select(sk("id_equipe").alias("equipe_sk"), sk("task").alias("task_sk"), "score_task")
            .join(equipe_etab, "equipe_sk")
            .select("equipe_sk", "task_sk", "etablissement_sk", F.lit(ANNEE_SCORES).alias("annee_sk"),
                    F.col("score_task").alias("score"),
                    F.lit(40.0).alias("score_max"),
                    (F.col("score_task") >= 40).cast("int").alias("est_reussite_totale"),
                    (F.col("score_task") <= 0).cast("int").alias("est_echec")))
save(fact_res, "fact_resultat_task", "Grain : équipe x exercice (les membres d une équipe ont le même score)")

# COMMAND ----------

SKILLS = [r[0] for r in spark.table("silver_competence").orderBy("ordre").select("competence_cle").collect()]
stack_expr = "stack({n}, {p}) AS (competence_cle, points_obtenus)".format(
    n=len(SKILLS), p=", ".join(f"'{c}', {c}" for c in SKILLS))
fact_comp = (spark.table("silver_resultat_task")
             .select("id_equipe", "task", F.expr(stack_expr))
             .join(spark.table("silver_task_competence"), ["task", "competence_cle"])
             .filter("poids > 0")                       # la compétence n'est pas mobilisée par l'exercice
             .select(sk("id_equipe").alias("equipe_sk"), sk("task").alias("task_sk"),
                     sk("competence_cle").alias("competence_sk"),
                     F.coalesce("points_obtenus", F.lit(0.0)).alias("points_obtenus"),
                     F.col("points_max").alias("points_possibles"))
             .join(equipe_etab, "equipe_sk")
             .withColumn("annee_sk", F.lit(ANNEE_SCORES)))
save(fact_comp, "fact_competence",
     "Grain : équipe x exercice x compétence. Taux de maîtrise = SUM(points_obtenus) / SUM(points_possibles)")

# COMMAND ----------

fact_conn = (spark.table("silver_connectivite_etab")
             .select(sk("etab_nk").alias("etablissement_sk"), F.col("annee").alias("annee_sk"),
                     "zone", "connexion", "meilleure_couverture", "etat_connectivite",
                     (F.col("connexion") == "Connecté").cast("int").alias("est_connecte"),
                     (F.col("connexion") == "Non connecté").cast("int").alias("est_non_connecte"),
                     (F.col("meilleure_couverture") == "4G").cast("int").alias("a_4g"),
                     (F.col("etat_connectivite") == "Bonne").cast("int").alias("est_bonne_connectivite"),
                     "nb_lignes_source"))
save(fact_conn, "fact_connectivite", "Grain : établissement x année de relevé (2016, 2017)")

# COMMAND ----------

# MAGIC %md ## 3. Contrôles d'intégrité référentielle et de cohérence des mesures

# COMMAND ----------

def orphelins(fact, key, dim):
    return spark.table(fact).join(spark.table(dim), key, "left_anti").count()

for fact, key, dim in [
    ("fact_participation_equipe", "equipe_sk", "dim_equipe"),
    ("fact_participation_equipe", "etablissement_sk", "dim_etablissement"),
    ("fact_resultat_task", "task_sk", "dim_task"),
    ("fact_resultat_task", "equipe_sk", "dim_equipe"),
    ("fact_resultat_task", "etablissement_sk", "dim_etablissement"),
    ("fact_competence", "competence_sk", "dim_competence"),
    ("fact_competence", "task_sk", "dim_task"),
    ("fact_competence", "etablissement_sk", "dim_etablissement"),
    ("fact_connectivite", "etablissement_sk", "dim_etablissement"),
    ("fact_connectivite", "annee_sk", "dim_annee"),
    ("dim_candidat", "equipe_sk", "dim_equipe"),
]:
    n = orphelins(fact, key, dim)
    dq(f"{fact}.{key} -> {dim}", fact, n == 0, f"{n} orphelin(s)")

for t, k in [("dim_etablissement", "etablissement_sk"), ("dim_equipe", "equipe_sk"), ("dim_candidat", "candidat_sk"),
             ("dim_task", "task_sk"), ("dim_competence", "competence_sk"), ("dim_annee", "annee_sk")]:
    df = spark.table(t)
    dq(f"clé {k} unique et non nulle", t,
       df.select(k).distinct().count() == df.count() and df.filter(F.col(k).isNull()).count() == 0, df.count())

# Cohérence : candidats et scores retrouvés à l'identique entre silver et gold
dq("nb candidats gold = silver", "fact_participation_equipe",
   fact_part.agg(F.sum("nb_candidats")).first()[0] == spark.table("silver_candidat").count(),
   fact_part.agg(F.sum("nb_candidats")).first()[0])
dq("somme des scores exercices gold = silver", "fact_resultat_task",
   abs(fact_res.agg(F.sum("score")).first()[0]
       - spark.table("silver_resultat_task").agg(F.sum("score_task")).first()[0]) < 1e-6, "écart nul attendu")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Contraintes PK / FK (Unity Catalog, informatives)
# MAGIC Non appliquées par le moteur, mais documentent le modèle et sont lues par les outils BI.

# COMMAND ----------

PKS = {"dim_annee": "annee_sk", "dim_etablissement": "etablissement_sk", "dim_equipe": "equipe_sk",
       "dim_candidat": "candidat_sk", "dim_task": "task_sk", "dim_competence": "competence_sk"}
for t, k in PKS.items():
    sql_safe(f"ALTER TABLE {t} ALTER COLUMN {k} SET NOT NULL")
    sql_safe(f"ALTER TABLE {t} ADD CONSTRAINT pk_{t} PRIMARY KEY ({k})")

FKS = [("fact_participation_equipe", "equipe", "equipe_sk", "dim_equipe"),
       ("fact_participation_equipe", "etablissement", "etablissement_sk", "dim_etablissement"),
       ("fact_participation_equipe", "annee", "annee_sk", "dim_annee"),
       ("fact_resultat_task", "equipe", "equipe_sk", "dim_equipe"),
       ("fact_resultat_task", "task", "task_sk", "dim_task"),
       ("fact_resultat_task", "etablissement", "etablissement_sk", "dim_etablissement"),
       ("fact_resultat_task", "annee", "annee_sk", "dim_annee"),
       ("fact_competence", "equipe", "equipe_sk", "dim_equipe"),
       ("fact_competence", "task", "task_sk", "dim_task"),
       ("fact_competence", "competence", "competence_sk", "dim_competence"),
       ("fact_competence", "etablissement", "etablissement_sk", "dim_etablissement"),
       ("fact_competence", "annee", "annee_sk", "dim_annee"),
       ("fact_connectivite", "etablissement", "etablissement_sk", "dim_etablissement"),
       ("fact_connectivite", "annee", "annee_sk", "dim_annee"),
       ("dim_equipe", "etablissement", "etablissement_sk", "dim_etablissement"),
       ("dim_candidat", "equipe", "equipe_sk", "dim_equipe"),
       ("dim_candidat", "etablissement", "etablissement_sk", "dim_etablissement")]
for t, name, col, dim in FKS:
    sql_safe(f"ALTER TABLE {t} ADD CONSTRAINT fk_{t}_{name} FOREIGN KEY ({col}) REFERENCES {dim}({PKS[dim]})")

# COMMAND ----------

# MAGIC %md ## 5. Journal qualité consolidé (toutes couches) → page « Qualité des données » dans Power BI

# COMMAND ----------

dq_04 = (spark.createDataFrame(DQ, "regle string, table_cible string, statut string, valeur string, detail string")
         .withColumn("notebook", F.lit("04_gold_star_schema"))
         .withColumn("controle_le", F.current_timestamp()))
dq_04.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dq_04")
qualite = reduce(lambda a, b: a.unionByName(b),
                 [spark.table(t) for t in ["dq_02a", "dq_03", "dq_04"]])
save(qualite, "gold_qualite_controles", "Journal des contrôles qualité de toutes les couches")
display(qualite.groupBy("notebook", "statut").count().orderBy("notebook"))

# COMMAND ----------

# MAGIC %md ## 6. Premiers résultats (sanity check métier)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT d.region,
# MAGIC        count(DISTINCT f.equipe_sk)                                   AS nb_equipes,
# MAGIC        sum(f.nb_candidats)                                           AS nb_candidats,
# MAGIC        round(avg(f.score_total), 1)                                  AS score_moyen_equipe
# MAGIC FROM fact_participation_equipe f JOIN dim_etablissement d USING (etablissement_sk)
# MAGIC WHERE f.a_participe
# MAGIC GROUP BY d.region ORDER BY score_moyen_equipe DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT c.categorie_sr, c.competence,
# MAGIC        round(100 * sum(f.points_obtenus) / sum(f.points_possibles), 1) AS taux_maitrise_pct
# MAGIC FROM fact_competence f JOIN dim_competence c USING (competence_sk)
# MAGIC GROUP BY ALL ORDER BY taux_maitrise_pct;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT t.exercice, round(avg(f.score), 1) AS score_moyen,
# MAGIC        round(100 * avg(f.est_reussite_totale), 1) AS pct_reussite_totale,
# MAGIC        round(100 * avg(f.est_echec), 1) AS pct_echec
# MAGIC FROM fact_resultat_task f JOIN dim_task t USING (task_sk)
# MAGIC GROUP BY t.exercice ORDER BY score_moyen;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT d.etat_connectivite, count(DISTINCT d.etablissement_sk) AS nb_etab,
# MAGIC        round(avg(f.score_total), 1) AS score_moyen_equipe
# MAGIC FROM fact_participation_equipe f JOIN dim_etablissement d USING (etablissement_sk)
# MAGIC WHERE f.a_participe GROUP BY d.etat_connectivite;
