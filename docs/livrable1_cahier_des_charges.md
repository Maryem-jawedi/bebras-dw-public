# Livrable 1 – Cahier des charges décisionnel

**Projet** : Learning Analytics BEBRAS – Data Warehouse Databricks + Power BI
**Équipe** : Amine Essid, Maryem Jawedi — II3-GL 2026-27
**Soutenance** : 7-8 décembre 2026

---

## 1. Contexte et problématique

### 1.1 Contexte
Une institution éducative a fait participer ses élèves à la campagne d'évaluation **BEBRAS / CASTOR** (édition **2018**) :
des équipes de 1 à 2 candidats résolvent 24 exercices (« tasks ») notés chacun sur 40 points. Chaque exercice mobilise,
avec un poids donné, des **compétences de pensée informatique** (Computational Thinking, 9 compétences), elles-mêmes
rattachées à **4 sous-compétences de raisonnement scientifique** (Scientific Reasoning).
Un second jeu de données décrit la **connectivité numérique** des établissements (relevés **2016 et 2017**).

### 1.2 Sources disponibles

| Source | Contenu | Volume | Grain |
|---|---|---|---|
| `fichier_merged.csv` | candidats, équipes, établissements, scores par exercice et points par compétence | 72 224 lignes | candidat × exercice |
| `Score_par_competenceFinal.csv` | total des points par compétence + table de correspondance CT → SR (2 lignes d'en-tête) | 6 902 lignes | candidat |
| `df_couverture.csv` | connexion, couverture Internet, zone (rurale/urbaine), gouvernorat | 196 lignes | établissement × année |

### 1.3 Problématique
Les informations sont **dispersées** dans trois fichiers hétérogènes (encodages différents, libellés d'établissements saisis
à la main, gouvernorats erronés, identifiants tronqués par Excel). Elles ne permettent pas d'analyse multidimensionnelle.

> **Comment fournir à quatre profils de décideurs une vision fiable et partagée des performances des élèves, de leurs
> compétences et de l'environnement numérique des établissements, afin de cibler les interventions pédagogiques
> et numériques ?**

### 1.4 Objectifs de la solution
1. Intégrer et **fiabiliser** les trois sources dans un Lakehouse Databricks (architecture médaillon Bronze → Silver → Gold).
2. Construire un **entrepôt dimensionnel** (schéma en constellation) interrogeable par Power BI.
3. Fournir un **rapport interactif** : une page par besoin décisionnel.
4. Aller au-delà du descriptif : **comparer CT et SR**, **segmenter** les établissements, **prioriser** les interventions
   (les 3 extensions optionnelles du sujet).

### 1.5 Périmètre et hypothèses
* **Scores = 2018 uniquement** (NB du sujet). La connectivité couvre 2016 et 2017 : il n'existe **aucune année commune**
  scores × connectivité. On associe donc à chaque établissement son **dernier état de connectivité connu** (hypothèse :
  l'infrastructure évolue lentement).
* **Pays** : Tunisie uniquement (les variantes « Tunis », « Tunise » sont des erreurs de saisie).
* Les membres d'une même équipe ont **toujours** les mêmes scores (vérifié sur 27 187 paires) : l'unité d'analyse des
  performances est l'**équipe**, pas le candidat.

---

## 2. Les décideurs

| # | Profil | Besoin principal | Pages Power BI |
|---|---|---|---|
| P1 | Responsable national de l'éducation | Suivre les performances globales, comparer les régions, repérer les établissements à accompagner, suivre l'évolution | P1, P6, P7 |
| P2 | Directeur d'établissement | Se comparer aux établissements similaires, identifier les compétences à améliorer | P2 |
| P3 | Expert pédagogique / responsable de formation / innovation pédagogique | Difficultés par exercice, par compétence CT et sous-compétence SR | P3, P4 |
| P4 | Responsable de la transformation numérique | Connectivité des établissements et lien avec les performances | P5 |

---

## 3. Questions décisionnelles

### Profil 1 – Responsable national (suivi global)
* Q1.1 Combien de candidats, d'équipes et d'établissements ont participé ?
* Q1.2 Quel est le score moyen (et médian) des équipes ? Comment les scores sont-ils distribués ?
* Q1.3 Quelles équipes ont obtenu les meilleurs et les moins bons résultats ?
* Q1.4 Comment se comparent les régions, gouvernorats et établissements ? (le pays est unique : Tunisie)
* Q1.5 Quels établissements nécessitent un accompagnement ?

### Profil 2 – Directeur d'établissement
* Q2.1 Mon établissement fait-il mieux ou moins bien que les établissements **similaires** (même type, même zone) ?
* Q2.2 Sur quelles compétences mon établissement est-il en retrait ? Lesquelles faut-il renforcer en priorité ?

### Profil 3 – Expert pédagogique
* Q3.1 Quels exercices sont les plus difficiles / les mieux réussis ?
* Q3.2 Les difficultés sur un exercice sont-elles générales ou propres à certaines régions ou établissements ?
* Q3.3 Quelles compétences CT sont les mieux et les moins maîtrisées ? Les profils diffèrent-ils entre régions, établissements, équipes ?
* Q3.4 Quels établissements ont un profil de compétences **déséquilibré** ?
* Q3.5 Quelles sous-compétences de raisonnement scientifique sont les moins développées ?
  Les profils CT et SR divergent-ils ? (extension 1)

### Profil 4 – Responsable de la transformation numérique
* Q4.1 Combien d'établissements sont connectés / non connectés ?
* Q4.2 Quelle est la couverture Internet (4G, 3G, 2G, zone blanche) par région ?
* Q4.3 Quels établissements ont une faible connectivité ?
* Q4.4 Les établissements bien connectés obtiennent-ils de meilleurs résultats ?
* Q4.5 Quelles régions cumulent **faibles performances** et **faibles infrastructures** ?

### Comparaison temporelle – Responsable national
* Q5.1 La connectivité progresse-t-elle entre 2016 et 2017 ? Dans quelles régions ?
* Q5.2 Score moyen, nombre de candidats et compétences entre campagnes : **non mesurable** avec les données fournies
  (une seule campagne de scores, 2018). Le rapport l'indique explicitement plutôt que d'afficher une fausse tendance.

### Extensions
* Q6.1 Quels groupes d'établissements ont des profils similaires en performance et connectivité ? (extension 2 – clustering)
* Q6.2 Quels établissements traiter en priorité ? (extension 3 – indice composite)

---

## 4. Dictionnaire des KPI par décideur

Conventions : les KPI sont des **mesures DAX** de la table `_Mesures` (fichier `powerbi/mesures.dax`), calculées sur les
tables Gold. *Équipes participantes* = équipes ayant au moins une réponse (`a_participe = vrai`) : les 28 équipes inscrites
sans aucune réponse sont exclues des moyennes, sinon elles tireraient les scores vers 0.

### 4.1 Profil 1 – Responsable national

| KPI | Définition / formule | Source (Gold) | Justification | Valeur 2018 |
|---|---|---|---|---|
| Nb Candidats | Σ candidats des équipes participantes | fact_participation_equipe | Volume de l'évaluation (Q1.1) | 6 864 |
| Nb Equipes | Nombre d'équipes participantes | fact_participation_equipe | L'équipe est l'unité notée (Q1.1) | 4 277 |
| Nb Etablissements Participants | Établissements distincts ayant ≥ 1 équipe participante | fact_participation_equipe | Couverture territoriale (Q1.1) | 107 |
| Score Moyen Equipe | Moyenne du score total officiel par équipe (sur 480 : 12 exercices × 40 au maximum par équipe) | fact_participation_equipe | Indicateur central de performance (Q1.2) | 212,0 |
| Score Median Equipe | Médiane du score total | fact_participation_equipe | Robuste aux valeurs extrêmes (scores 0 → 452) | 215,0 |
| Tranche de score | Équipes par tranche de 25 points | fact_participation_equipe | Distribution des scores (Q1.2) | — |
| Rang Equipe (desc / asc) | Classement dense des équipes | dim_equipe + fait | Top 10 / Flop 10 (Q1.3) | — |
| Score Moyen National | Score moyen sans filtre établissement/équipe | idem | Référence de comparaison | 212,0 |
| Ecart Score vs National | Score moyen − Score moyen national | idem | Comparer région / établissement (Q1.4) | — |
| Nb Etab Sous Moyenne | Établissements dont le score < 90 % du national | idem | Établissements à accompagner (Q1.5) | — |

### 4.2 Profil 2 – Directeur d'établissement

| KPI | Définition / formule | Source | Justification |
|---|---|---|---|
| Score Moyen Etab Similaires | Score moyen des établissements de **même type et même zone**, hors établissement sélectionné | fact_participation_equipe, dim_etablissement | Une comparaison n'a de sens qu'entre pairs : un lycée urbain n'est pas comparable à une école primaire rurale (Q2.1) |
| Taux Maitrise Etab Similaires | Taux de maîtrise par compétence des établissements similaires | fact_competence | Profil de référence par compétence (Q2.2) |
| Ecart vs Similaires (pts) | 100 × (taux de maîtrise − taux des similaires) | fact_competence | Écart lisible en points de pourcentage |
| Competence A Renforcer | « À renforcer » si maîtrise < 45 % **ou** ≥ 5 pts sous la moyenne nationale | fact_competence | Règle simple et explicable pour un directeur (Q2.2) |

### 4.3 Profil 3 – Expert pédagogique

| KPI | Définition / formule | Source | Justification | Valeur 2018 |
|---|---|---|---|---|
| Taux Reussite (exercice) | Σ points obtenus / Σ points maximum | fact_resultat_task | Compare des exercices de barèmes différents (Q3.1) | 16 % (Poésie) → 80 % (Différence de taille) |
| % Echec | Part des équipes ayant 0 à l'exercice | fact_resultat_task | Distingue « difficile pour tous » de « raté par certains » | 70 % (Poésie) |
| % Reussite Totale | Part des équipes ayant le score maximum | fact_resultat_task | Exercices bien maîtrisés (Q3.1) | — |
| Etab En Difficulte | 1 si le taux de réussite de l'établissement sur l'exercice est ≥ 15 pts sous le national | fact_resultat_task | Difficulté localisée (Q3.2) | — |
| Taux Maitrise (compétence) | **Σ points obtenus / Σ points possibles** (points possibles = 40 × poids de la compétence dans l'exercice) | fact_competence | Pondère chaque exercice selon la part de la compétence qu'il mobilise ; une moyenne des taux donnerait le même poids à un exercice qui mobilise à peine la compétence (Q3.3) | 45 % (Decomposition) → 53 % (Abstraction) |
| Rang Competence | Classement des compétences (1 = la moins maîtrisée) | fact_competence | Priorisation pédagogique (Q3.3) | — |
| Coefficient de variation CT | Écart-type / moyenne des 9 taux CT d'un établissement | gold_profil_etablissement | Mesure le **déséquilibre** d'un profil indépendamment de son niveau (Q3.4) | seuil Q3 = 0,125 → 23 établissements |
| Taux SR par catégorie | Σ points / Σ points possibles agrégés par catégorie SR | fact_competence + dim_competence | Sous-compétences de raisonnement scientifique (Q3.5) | 47,8 % (Data analysis) → 50,6 % (Quantitative) |
| Ecart CT − SR | Indice CT − indice SR par établissement | gold_profil_etablissement | Extension 1 : divergence des deux profils (Q3.5) | — |

### 4.4 Profil 4 – Transformation numérique

| KPI | Définition / formule | Source | Justification | Valeur |
|---|---|---|---|---|
| Nb Etab Connectes / Non Connectes / Connexion Inconnue | Établissements par statut de connexion (filtrer l'année) | fact_connectivite | Q4.1 | 46 / 9 / 131 relevés |
| % Couverture 4G | Part des établissements dont la meilleure couverture est la 4G | fact_connectivite | Couverture par région (Q4.2) | 71 % (2016), 53 % (2017) |
| % Bonne Connectivite | Part des établissements à l'état « Bonne » (règle du sujet : connecté, sinon 4G) | fact_connectivite | KPI synthétique imposé par le sujet (Q4.3) | 83 % (2016), 64 % (2017) |
| Score Moyen Bonne / Mauvaise Connectivite et écart | Score moyen des équipes selon l'état de connectivité de leur établissement | fact_participation_equipe + dim_etablissement | Association connectivité × performance (Q4.4) | 215,5 vs 192,4 (+23,1) |
| Quadrant région | Faible perf. si score < moyenne nationale ; faible infra si % bonne connectivité < moyenne nationale | gold_profil_region | Régions cumulant les deux faiblesses (Q4.5) | 10 gouvernorats |

### 4.5 Comparaison temporelle

| KPI | Définition | Justification |
|---|---|---|
| % Bonne Connectivite 2016 / 2017 et évolution (pts) | État de connectivité par année de relevé | Seule évolution mesurable (Q5.1) |
| Tendance Region | ▲ / ▼ / = selon l'évolution, « Non comparable » si une année manque | Régions qui progressent ou reculent |
| Nb Etab Suivis 2 Annees | Établissements relevés en 2016 **et** 2017 | 9 seulement : les relevés portent surtout sur des établissements différents → les évolutions sont **indicatives** |

### 4.6 Extensions

| KPI | Définition | Justification |
|---|---|---|
| Cluster (K-Means, K = 3) | Segmentation sur taux de réussite, indices CT et SR, % d'échec, déséquilibre, connectivité (variables standardisées) ; K choisi par le score de silhouette (0,599) | Proposer des actions par groupe plutôt qu'au cas par cas (extension 2) |
| Indice de priorité ∈ [0, 1] | 0,5 × (1 − réussite normalisée) + 0,3 × (1 − compétence la plus faible normalisée) + 0,2 × connectivité mauvaise | Combine performance, compétence et infrastructure ; classes Haute (top 20 %), Moyenne, Faible (extension 3) |

**Choix des seuils** : établissement « fiable » = au moins 5 équipes (en dessous, une moyenne est trop instable pour être
classée) ; région fiable = au moins 10 équipes. Les poids de l'indice de priorité sont un **choix explicite**, à valider
avec les décideurs.

---

## 5. Exigences de qualité des données (rappel, détaillées dans le Livrable 2)
* Aucune perte de ligne entre Bronze et Silver sans justification tracée.
* 53 règles de qualité automatisées, consultables dans `gold_qualite_controles` et sur la page P8 du rapport (53/53 OK).
* Anomalies traitées : encodage UTF-8 doublement encodé (4 517 lignes), identifiants tronqués par Excel (17 candidats,
  6 équipes, aucune collision), gouvernorats contradictoires avec la ville (14 lignes), libellés d'établissements multiples
  (114 libellés → 107 établissements), doublons de connectivité (196 → 186), 36 équipes dont le total officiel ≠ somme des exercices.

## 6. Limites connues
* Pas de seconde campagne de scores : l'évolution des performances n'est pas mesurable.
* Connectivité et scores ne portent pas sur la même année ; l'association connectivité × performance est une
  **corrélation**, pas une causalité. Elle dépend du niveau scolaire : marquée pour les collèges (238 vs 172) et les lycées
  (254 vs 175), inversée pour le primaire et le préparatoire.
* 1 établissement des scores (College Pilote Sidi Bouzid) n'a pas de relevé de connectivité.
