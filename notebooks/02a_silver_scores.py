# Databricks notebook source
# MAGIC %md
# MAGIC # 02a - Silver : scores, équipes, candidats, exercices, compétences  *(Amine Essid)*
# MAGIC
# MAGIC **Entrées** : `bronze_scores_task`, `bronze_scores_competence`, `bronze_mapping_ct_sr`
# MAGIC
# MAGIC **Sorties**
# MAGIC | Table | Grain | Contenu |
# MAGIC |---|---|---|
# MAGIC | `silver_resultat_task` | équipe × exercice | score de l'exercice + points par compétence CT |
# MAGIC | `silver_equipe` | équipe | établissement, taille, score total officiel vs recalculé |
# MAGIC | `silver_candidat` | candidat | équipe, ID tronqué ou non |
# MAGIC | `silver_task` | exercice | score max, a des compétences ou non |
# MAGIC | `silver_task_competence` | exercice × compétence | poids de la compétence dans l'exercice |
# MAGIC | `silver_competence` | compétence CT | catégorie et sous-compétence de raisonnement scientifique (SR) |
# MAGIC | `dq_02a` | règle | journal des contrôles qualité |
# MAGIC
# MAGIC ### Constats de l'exploration (justifient les choix)
# MAGIC 1. **Les membres d'une équipe ont exactement les mêmes scores** sur chaque exercice (27 187 couples équipe×exercice vérifiés)
# MAGIC    → le grain naturel des résultats est **équipe × exercice**, pas candidat × exercice (sinon double comptage).
# MAGIC 2. **Points de compétence = score de l'exercice × poids fixe** (poids constant par exercice et compétence)
# MAGIC    → on peut calculer un **taux de maîtrise** = points obtenus / points possibles.
# MAGIC 3. `Score_par_competenceFinal.csv` = **somme exacte** des points de `fichier_merged` par candidat
# MAGIC    → source redondante, utilisée comme **contrôle de réconciliation**.
# MAGIC 4. Accents **doublement encodés** (`Privé` stocké `PrivÃ©`) dans `fichier_merged`.
# MAGIC 5. 17 IDs candidats et des IDs d'équipes en **notation scientifique** (Excel) : chiffres perdus, mais **aucune collision**.

# COMMAND ----------

CATALOG, SCHEMA = "workspace", "bebras"
spark.sql(f"USE {CATALOG}.{SCHEMA}")

import re
import unicodedata
from pyspark.sql import functions as F, types as T, Window

SCORE_MAX_TASK = 40.0   # barème CASTOR : version la plus difficile d'un exercice = 40 points

SKILLS = ["reformulating_problem", "recursive", "abstraction_and_modeling", "decomposition", "evaluating",
          "hypothesis_generation", "heuristic_reasoning", "data_management_processing",
          "data_management_representation"]

DQ = []
def dq(regle, table, ok, valeur, detail=""):
    """Journalise une règle qualité (affichée + écrite dans dq_02a)."""
    DQ.append((regle, table, "OK" if ok else "KO", str(valeur), detail))
    print(f"{'OK ' if ok else 'KO '} [{table}] {regle} -> {valeur} {detail}")

def fix_mojibake(c):
    """'PrivÃ©' -> 'Privé' : texte UTF-8 relu en Latin-1 puis réencodé. On ne touche qu'aux valeurs abîmées."""
    return F.when(c.contains("Ã"), F.decode(F.encode(c, "ISO-8859-1"), "UTF-8")).otherwise(c)

def to_snake(name):
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()

# COMMAND ----------

# MAGIC %md ## 1. Typage et nettoyage ligne à ligne

# COMMAND ----------

b = spark.table("bronze_scores_task")

typed = b.select(
    F.trim("id_candidat").alias("id_candidat"),
    F.trim("id_equipe").alias("id_equipe"),
    F.col("num_equipe").cast("int").alias("num_equipe"),
    F.col("nombre_equipe").cast("int").alias("nombre_membres"),
    F.col("score_total_equipe").cast("double").alias("score_total_officiel"),
    F.trim("task").alias("task"),
    F.col("score_task").cast("double").alias("score_task"),
    F.trim(fix_mojibake(F.col("etablissement"))).alias("etablissement"),
    F.trim(fix_mojibake(F.col("region_etablissement"))).alias("ville_source"),
    F.trim("code_zipe").alias("code_postal"),
    F.trim("pays").alias("pays_source"),
    *[F.col(c).cast("double").alias(c) for c in SKILLS],
)  # pas de .cache() : non supporté sur le compute serverless (Free Edition)
# Colonne `Unnamed: 9` (foreign/paris) : artefact d'export pandas sans signification -> non reprise.

n = typed.count()
dq("aucune ligne perdue au typage", "bronze_scores_task", n == b.count(), n)
dq("encodage réparé (plus de 'Ã')", "silver", typed.filter(F.col("etablissement").contains("Ã")
                                                   | F.col("ville_source").contains("Ã")).count() == 0, "0 attendu")
dq("pays : uniquement des villes tunisiennes saisies à la place du pays", "silver",
   typed.filter(~F.col("pays_source").isin("Tunisie", "Tunis", "Tunise", "Kelibia")).count() == 0,
   [r[0] for r in typed.select("pays_source").distinct().collect()], "-> tout est normalisé en 'Tunisie'")
display(typed.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Identifiants abîmés par Excel : y a-t-il des collisions ?
# MAGIC Un ID comme `1,82593E+14` a perdu ses chiffres. **Risque** : deux candidats différents réduits au même ID.
# MAGIC **Test** : un ID tronqué qui couvre plusieurs équipes, plusieurs établissements, ou le même exercice deux fois
# MAGIC serait une collision. Si aucune collision → on garde ces candidats (les supprimer fausserait les comptages)
# MAGIC avec un indicateur `id_tronque` pour la traçabilité.

# COMMAND ----------

cand_chk = typed.groupBy("id_candidat").agg(
    F.countDistinct("id_equipe").alias("nb_equipes"),
    F.countDistinct("etablissement").alias("nb_etabs"),
    F.count("task").alias("nb_lignes"),
    F.countDistinct("task").alias("nb_tasks"))
tronq = cand_chk.filter(F.col("id_candidat").contains("E+"))
coll = tronq.filter("nb_equipes > 1 OR nb_etabs > 1 OR nb_lignes > nb_tasks").count()
dq("IDs candidats tronqués sans collision", "candidat", coll == 0, f"{tronq.count()} IDs tronqués, {coll} collision(s)")
dq("1 candidat = 1 équipe", "candidat", cand_chk.filter("nb_equipes > 1").count() == 0, "0 attendu")
dq("pas d'exercice en double par candidat", "candidat", cand_chk.filter("nb_lignes > nb_tasks").count() == 0, "0 attendu")

team_chk = typed.groupBy("id_equipe").agg(
    F.countDistinct("id_candidat").alias("nb_cand"),
    F.max("nombre_membres").alias("nombre_membres"),
    F.countDistinct("nombre_membres").alias("v_membres"),
    F.countDistinct("etablissement").alias("nb_etabs"),
    F.countDistinct("score_total_officiel").alias("v_total"))
t_tronq = team_chk.filter(F.col("id_equipe").contains("E+"))
t_coll = t_tronq.filter("nb_cand > nombre_membres OR nb_etabs > 1").count()
dq("IDs équipes tronqués sans collision", "equipe", t_coll == 0, f"{t_tronq.count()} IDs tronqués, {t_coll} collision(s)")
dq("nb candidats = Nombre_equipe", "equipe", team_chk.filter("nb_cand != nombre_membres").count() == 0, "0 écart attendu")
dq("1 équipe = 1 établissement", "equipe", team_chk.filter("nb_etabs > 1 OR v_membres > 1").count() == 0, "0 attendu")
dq("score total unique par équipe", "equipe", team_chk.filter("v_total > 1").count() == 0, "0 attendu")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. `silver_resultat_task` (grain équipe × exercice)
# MAGIC Vérifié d'abord : les membres d'une même équipe ont des scores identiques → on garde une ligne par équipe et exercice.

# COMMAND ----------

with_task = typed.filter(F.col("task").isNotNull())
dq("lignes sans exercice (équipes inscrites sans réponse)", "silver_resultat_task", True,
   typed.filter(F.col("task").isNull()).count(), "exclues des résultats, gardées dans silver_equipe/candidat")

incoh = (with_task.groupBy("id_equipe", "task")
         .agg(*[F.countDistinct(c).alias(c) for c in ["score_task"] + SKILLS])
         .filter(" OR ".join(f"{c} > 1" for c in ["score_task"] + SKILLS)).count())
dq("membres d'une équipe : scores identiques", "silver_resultat_task", incoh == 0, f"{incoh} incohérence(s)")

resultat = (with_task
            .dropDuplicates(["id_equipe", "task"])
            .select("id_equipe", "task", "score_task", *SKILLS))
dq("score_task <= 40", "silver_resultat_task",
   resultat.filter(F.col("score_task") > SCORE_MAX_TASK).count() == 0, "0 au-dessus du barème")
n_neg = resultat.filter(F.col("score_task") < 0).count()
dq("scores négatifs (pénalité mauvaise réponse)", "silver_resultat_task", n_neg <= 10, n_neg,
   "valeur réelle conservée (1 équipe, -2 pts) ; signalée, pas corrigée")
resultat.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_resultat_task")
resultat = spark.table("silver_resultat_task")
print(resultat.count(), "lignes équipe × exercice")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. `silver_equipe`
# MAGIC Pour 53 équipes (~1 %), le **score total officiel ≠ somme des exercices** (écarts multiples de 10 : des lignes
# MAGIC d'exercices manquent dans l'extraction). Règle : le **total officiel** sert aux KPI « score d'équipe »,
# MAGIC la somme recalculée sert aux analyses par exercice ; l'écart est conservé et signalé.

# COMMAND ----------

team_attr = typed.groupBy("id_equipe").agg(
    F.first("num_equipe", ignorenulls=True).alias("num_equipe"),
    F.first("nombre_membres", ignorenulls=True).alias("nombre_membres"),
    F.first("etablissement", ignorenulls=True).alias("etablissement"),
    F.first("ville_source", ignorenulls=True).alias("ville_source"),
    F.first("code_postal", ignorenulls=True).alias("code_postal"),
    F.max("score_total_officiel").alias("score_total_officiel"),
    F.countDistinct("id_candidat").alias("nb_candidats"))
team_calc = resultat.groupBy("id_equipe").agg(
    F.sum("score_task").alias("score_total_calcule"),
    F.count("*").alias("nb_tasks"))

equipe = (team_attr.join(team_calc, "id_equipe", "left")
          .fillna(0, ["score_total_calcule", "nb_tasks"])
          .withColumn("a_participe", F.col("nb_tasks") > 0)
          .withColumn("ecart_total", F.col("score_total_officiel") - F.col("score_total_calcule"))
          .withColumn("id_tronque", F.col("id_equipe").contains("E+")))

n_ecart = equipe.filter("a_participe AND ecart_total != 0").count()
dq("total officiel = somme des exercices", "silver_equipe", n_ecart / equipe.count() < 0.02,
   f"{n_ecart} équipes avec écart", "seuil toléré 2 % ; écart conservé dans ecart_total")
dq("équipes sans réponse", "silver_equipe", True, equipe.filter("NOT a_participe").count(), "exclues des moyennes")
equipe.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_equipe")

# COMMAND ----------

# MAGIC %md ## 5. `silver_candidat`

# COMMAND ----------

candidat = (typed.groupBy("id_candidat").agg(
                F.first("id_equipe").alias("id_equipe"),
                F.countDistinct("task").alias("nb_tasks"))
            .withColumn("a_participe", F.col("nb_tasks") > 0)
            .withColumn("id_tronque", F.col("id_candidat").contains("E+")))
dq("candidats uniques", "silver_candidat", candidat.count() == typed.select("id_candidat").distinct().count(),
   candidat.count())
candidat.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_candidat")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Compétences : `silver_competence` (CT → SR)
# MAGIC Dans l'en-tête Excel, `Experimental Design` était une **cellule fusionnée** sur 3 colonnes
# MAGIC (Recursive, Abstraction, Decomposition) : à l'export CSV seule la 1re garde la valeur.
# MAGIC On **propage la dernière valeur non vide** (forward fill) selon l'ordre des colonnes.

# COMMAND ----------

w = Window.orderBy("ordre").rowsBetween(Window.unboundedPreceding, 0)
to_snake_udf = F.udf(to_snake, T.StringType())
competence = (spark.table("bronze_mapping_ct_sr")
              .withColumn("ordre", F.col("ordre").cast("int"))
              .withColumn("categorie_sr", F.last("categorie_sr", ignorenulls=True).over(w))
              .select(
                  "ordre",
                  to_snake_udf("competence_ct").alias("competence_cle"),
                  F.concat(F.upper(F.substring(F.trim("competence_ct"), 1, 1)),
                           F.substring(F.trim("competence_ct"), 2, 100)).alias("competence"),
                  F.trim("categorie_sr").alias("categorie_sr"),
                  F.concat(F.upper(F.substring(F.trim("sous_competence_sr"), 1, 1)),
                           F.substring(F.trim("sous_competence_sr"), 2, 200)).alias("sous_competence_sr")))
dq("9 compétences, toutes rattachées à une catégorie SR", "silver_competence",
   competence.count() == 9 and competence.filter(F.col("categorie_sr").isNull()).count() == 0, competence.count())
dq("clés compétences = colonnes de scores", "silver_competence",
   sorted(r[0] for r in competence.select("competence_cle").collect()) == sorted(SKILLS), "9/9")
display(competence)
competence.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_competence")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Exercices : `silver_task` et `silver_task_competence`
# MAGIC Poids d'une compétence dans un exercice = points de compétence / score de l'exercice (constant, vérifié).
# MAGIC Points possibles = poids × 40. Les exercices `Formes combinees` et `Image compressee` n'ont **aucune**
# MAGIC compétence renseignée dans la source : ils comptent pour le score, pas pour l'analyse des compétences.

# COMMAND ----------

stack_expr = "stack({n}, {pairs}) AS (competence_cle, points)".format(
    n=len(SKILLS), pairs=", ".join(f"'{c}', {c}" for c in SKILLS))
long = resultat.select("id_equipe", "task", "score_task", F.expr(stack_expr))

poids = (long.filter((F.col("score_task") > 0) & F.col("points").isNotNull())
         .withColumn("poids", F.round(F.when(F.col("score_task") != 0, F.col("points") / F.col("score_task")), 6))  # mode ANSI : jamais de division par 0
         .groupBy("task", "competence_cle")
         .agg(F.max("poids").alias("poids"), F.countDistinct("poids").alias("nb_poids")))
dq("poids constant par exercice × compétence", "silver_task_competence",
   poids.filter("nb_poids > 1").count() == 0, f"{poids.filter('nb_poids > 1').count()} variation(s)")

task_comp = (poids.select("task", "competence_cle", "poids")
             .withColumn("points_max", F.col("poids") * F.lit(SCORE_MAX_TASK)))
task_comp.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_task_competence")

task = (resultat.groupBy("task").agg(
            F.max("score_task").alias("score_max_observe"),
            F.count("*").alias("nb_equipes"))
        .join(task_comp.filter("poids > 0").groupBy("task").agg(F.count("*").alias("nb_competences")), "task", "left")
        .fillna(0, ["nb_competences"])
        .withColumn("score_max_reference", F.lit(SCORE_MAX_TASK))
        .withColumn("a_competences", F.col("nb_competences") > 0))
dq("24 exercices", "silver_task", task.count() == 24, task.count())
display(task.orderBy("task"))
task.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_task")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Réconciliation avec `Score_par_competenceFinal.csv`
# MAGIC Pour chaque candidat : somme des points de compétence (via son équipe) **=** valeur du fichier de compétences ?

# COMMAND ----------

per_cand = (candidat.select("id_candidat", "id_equipe")
            .join(resultat, "id_equipe")
            .groupBy("id_candidat")
            .agg(*[F.sum(F.coalesce(F.col(c), F.lit(0.0))).alias(c) for c in SKILLS]))
fichier = spark.table("bronze_scores_competence").select(
    F.trim("id_candidat").alias("id_candidat"),
    *[F.coalesce(F.col(c).cast("double"), F.lit(0.0)).alias(f"f_{c}") for c in SKILLS])
rec = fichier.join(per_cand, "id_candidat", "left").fillna(0.0)
ecarts = rec.filter(" OR ".join(f"abs({c} - f_{c}) > 0.05" for c in SKILLS))
dq("tous les candidats du fichier compétences existent dans les scores", "reconciliation",
   fichier.join(candidat, "id_candidat", "left_anti").count() == 0, "0 orphelin attendu")
dq("points recalculés = fichier de compétences", "reconciliation", ecarts.count() == 0,
   f"{ecarts.count()} candidat(s) en écart sur {rec.count()}")
display(ecarts.limit(10))

# COMMAND ----------

# MAGIC %md ## 9. Journal qualité

# COMMAND ----------

dq_df = (spark.createDataFrame(DQ, "regle string, table_cible string, statut string, valeur string, detail string")
         .withColumn("notebook", F.lit("02a_silver_scores"))
         .withColumn("controle_le", F.current_timestamp()))
dq_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("dq_02a")
display(dq_df)
