# Répartition du travail

Soutenance : 7–8 décembre 2026. Chaque membre a une part technique **et** une part rédactionnelle.

## Vue d'ensemble

| Partie | @Daehkcarc-sys | @Maryem-jawedi |
|---|---|---|
| **Databricks – Bronze** (ingestion) | ✅ fait (`notebooks/01_bronze_ingestion.py`) | lire / exécuter pour comprendre |
| **Databricks – Silver scores** (nettoyage scores, IDs, rapprochement des établissements) | ✔ | |
| **Databricks – Silver connectivité** (`notebooks/02b_silver_couverture.py`) | relecture | ✔ |
| **Databricks – Gold** (schéma en étoile, tables Delta) | ✔ | relecture |
| **Extension 2 – Clustering des établissements** (`notebooks/06_clustering.py`) | relecture | ✔ |
| **Extensions 1 & 3** (CT vs SR, indicateur composite de priorité) | ✔ | |
| **Power BI – modèle + mesures DAX communes** | ✔ | |
| **Power BI – pages Profils 1, 2, 3** | ✔ | |
| **Power BI – pages Profil 4 (connectivité) + Comparaison temporelle** | | ✔ |
| **Livrable 1 – Cahier des charges** (contexte, KPI par décideur, questions décisionnelles) | | ✔ |
| **Livrable 2 – Conception DW** (architecture, granularités, dictionnaire, mapping, règles qualité) | ✔ | relecture |
| **Slides de soutenance** | moitié technique | structure + moitié métier |

## Tâches de @Maryem-jawedi (dans l'ordre)

### 1. Mise en place (30 min)
- Créer un compte **Databricks Free Edition** : https://www.databricks.com/learn/free-edition
- Accepter l'invitation au dépôt GitHub, cloner ou télécharger le ZIP.
- Importer `notebooks/01_bronze_ingestion.py` (Workspace → Import), exécuter la 1re cellule,
  téléverser les 3 CSV de `data/` dans le Volume `workspace.bebras.raw`, puis **Run all**.
  Toutes les lignes du contrôle final doivent afficher `OK`.

### 2. Livrable 1 – Cahier des charges (non technique, à commencer tout de suite)
Source : sujet du projet (non publié), sections 2, 4 et 5.
- Contexte et problématique (1/2 page).
- Pour **chaque décideur** (4 profils + comparaison temporelle) : tableau
  `KPI | Définition | Formule | Granularité | Visualisation | Justification`.
  Exemple : `Score moyen par équipe | moyenne de Score_Total_equipe | AVG(score_total_equipe) | équipe | carte KPI + histogramme | indicateur global demandé par le responsable national`.
- Liste des questions décisionnelles (ex. « Quelles régions cumulent faible score et faible connectivité ? »).
- Format : Word/Google Docs, mis dans `docs/livrable1_cahier_des_charges.*`.

### 3. Silver connectivité – `notebooks/02b_silver_couverture.py` (technique, PySpark)
Un squelette avec des `TODO` est fourni. À partir de `bronze_couverture` :
1. Nettoyer les textes : `trim`, minuscules, suppression des accents (`Béja`/`beja`, `Gabès`, `Mednine`/`Medenine`, `mnastir`).
2. Corriger `pays` (`Tunis`, `Tunise` → `Tunisie`).
3. Normaliser `qualification` (`rural`/`rurale` → `Rurale`, `urbaine` → `Urbaine`).
4. Normaliser `connexion` (`connecté`/`Connecté` → `Connecté`, `non connecté` → `Non connecté`, vide → `Inconnu`).
5. Normaliser `couverture_d_internet` → une colonne `meilleure_couverture` (`4G`, `3G`, `2G`, `Zone blanche`)
   = la meilleure technologie citée (ex. `2G/3G` → `3G`, `4G/2G` → `4G`).
6. Calculer **`etat_connectivite`** avec la règle du sujet :
   connecté → `Bonne` ; sinon `meilleure_couverture = 4G` → `Bonne` ; sinon `Mauvaise`.
7. Ajouter `nom_etab_cle` = nom d'établissement normalisé (minuscules, sans accents, espaces simples) — servira de clé de jointure.
8. Contrôles qualité : nombre de lignes = 196, aucune valeur nulle dans `etat_connectivite`, pas de doublon sur `(nom_etab_cle, year)`.
9. Écrire la table `silver_couverture`.

Tester en local (optionnel) : `python tools/run_local.py notebooks/01_bronze_ingestion.py notebooks/02b_silver_couverture.py`

### 4. Extension 2 – Clustering (technique — Gold est prêt)
`notebooks/06_clustering.py` (squelette avec TODO) : K-Means (Spark MLlib) sur les établissements avec
score moyen, profil de compétences moyen, état de connectivité. Choisir k (méthode du coude / silhouette),
nommer les clusters (ex. « bonnes perfs / bien connectés »), écrire `gold_cluster_etablissement`.

### 5. Power BI – 2 pages
Sur le modèle commun (fourni par @Daehkcarc-sys) — tout est décrit dans `powerbi/GUIDE_POWERBI.md` (pages P5 et P6) et les mesures dans `powerbi/mesures.dax` (dossiers 5 et 6), à compléter/améliorer :
- **Page Connectivité (Profil 4)** : nb établissements connectés / non connectés, couverture par région,
  établissements à faible connectivité, score moyen selon l'état de connectivité, régions « faible perf + faible infra ».
- **Page Comparaison temporelle** : connectivité 2016 vs 2017 par région.
  ⚠️ Les scores n'existent que pour 2018 et chaque établissement n'apparaît qu'une seule année dans le fichier
  de couverture : le dire clairement sur la page (limite des données).
- Écrire ses propres mesures DAX pour ces pages (ex. `% Etab Bonne Connectivité`).

### 6. Slides
Plan de la présentation + partie métier (contexte, besoins, KPI, recommandations).
