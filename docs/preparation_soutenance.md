# Préparation de la soutenance – Learning Analytics BEBRAS

**Pour** : Amine et Maryem · **Soutenance** : 7-8 décembre 2026
Document interne : le projet expliqué de bout en bout, les chiffres à connaître et les questions probables du jury.

---

## 1. Le pitch en 30 secondes

> Une institution a fait passer le concours BEBRAS 2018 à ses élèves. Les données étaient réparties dans trois fichiers
> sales : encodage cassé, identifiants tronqués par Excel, noms d'établissements écrits de plusieurs façons, gouvernorats faux.
> Nous avons construit un entrepôt de données sur Databricks (architecture médaillon Bronze → Silver → Gold, schéma en
> constellation), vérifié par 53 règles de qualité, puis un rapport Power BI de 8 pages, une par besoin de décideur.
> Nous sommes allés au-delà du descriptif : comparaison CT / SR, segmentation K-Means et indice de priorité, pour dire
> **quels établissements aider en premier et sur quelle compétence**.

---

## 2. Le projet de A à Z

### 2.1 Les sources

| Fichier | Contenu | Grain | Volume |
|---|---|---|---|
| `fichier_merged.csv` | candidats, équipes, établissements, score par exercice, points par compétence | candidat × exercice | 72 224 lignes |
| `Score_par_competenceFinal.csv` | total par compétence + correspondance CT → SR (2 lignes d'en-tête, cellules fusionnées) | candidat | 6 902 lignes |
| `df_couverture.csv` | connexion, couverture Internet, zone rurale / urbaine | établissement × année (2016, 2017) | 196 lignes |
| `ref_*.csv` (créés par nous) | ville → gouvernorat, gouvernorat → région, alias d'établissements validés | — | — |

### 2.2 Ce qu'on a découvert en explorant (avant de modéliser)

* **Les deux membres d'une équipe ont toujours le même score** (27 187 paires vérifiées) → l'unité d'analyse est l'**équipe**, pas le candidat.
* **Le fichier de compétences est la somme exacte du fichier principal** → il ne sert pas de source mais de **contrôle de réconciliation** (6 902 / 6 902 identiques).
* **Les points d'une compétence = score de l'exercice × un poids constant** par (exercice, compétence) → on peut calculer des points *possibles* (40 × poids) et donc un vrai **taux de maîtrise**.
* **Scores = 2018 uniquement, connectivité = 2016-2017** : aucune année commune.

### 2.3 Les anomalies et nos décisions

| Anomalie | Volume | Décision |
|---|---|---|
| Accents doublement encodés (`PrivÃ©`) | 4 517 lignes | réparés (latin-1 → utf-8), seulement sur les valeurs contenant `Ã` |
| ID en notation scientifique (Excel) | 17 candidats, 6 équipes | **conservés** + indicateur `id_tronque`, après test : 0 collision |
| Pays = une ville (`Tunis`, `Tunise`, `Kelibia`) | 1 723 lignes | → `Tunisie` |
| Gouvernorat contradictoire avec la ville | 14 lignes | gouvernorat **déduit de la ville** (référentiel) |
| Même établissement écrit différemment | 114 libellés → 107 établissements | clé normalisée + alias validés à la main + contrôle par code postal |
| Doublons de connectivité | 196 → 186 relevés | ligne la plus renseignée conservée |
| Total officiel ≠ somme des exercices | 36 équipes (0,8 %) | total officiel pour les KPI d'équipe (lignes manquantes dans l'extraction) |
| Équipes inscrites sans aucune réponse | 28 équipes | gardées (`a_participe = faux`) mais **exclues des moyennes** |
| Scores négatifs | 3 lignes | conservés, signalés (pénalité) |

**Phrase clé** : *« On vérifie avant de corriger, et chaque correction est tracée par une règle de qualité. »*

### 2.4 Le pipeline Databricks (7 notebooks)

| Notebook | Couche | Ce qu'il fait | Auteur |
|---|---|---|---|
| `01_bronze_ingestion` | Bronze | lit les CSV du Volume, **tout en string** (un ID à 18 chiffres perdrait des chiffres en double), ajoute `_source_file`, `_ingested_at` | Amine |
| `02a_silver_scores` | Silver | encodage, typage, IDs, dépivotage des 9 compétences (`stack`), table CT → SR | Amine |
| `02b_silver_couverture` | Silver | nettoyage connectivité, `meilleure_couverture`, `etat_connectivite` (règle du sujet), dédoublonnage (établissement, année) | Maryem |
| `03_silver_etablissement` | Silver | **référentiel unique** des établissements (rapprochement scores ↔ couverture) | Amine |
| `04_gold_star_schema` | Gold | 6 dimensions, 4 faits, clés `xxhash64`, contrôles PK / FK | Amine |
| `05_gold_profils_extensions` | Gold | profils établissement / région, extension 1 (CT vs SR), extension 3 (indice de priorité), journal qualité | Amine |
| `06_clustering` | Gold | extension 2 : K-Means (Spark MLlib), choix de K par silhouette | Maryem |

Contraintes de Databricks Free Edition (serverless) : pas de `.cache()`, mode ANSI (une division par zéro lève une erreur → divisions protégées).

### 2.5 Le modèle : constellation

| Fait | Grain | Lignes |
|---|---|---|
| `fact_participation_equipe` | équipe | 4 305 |
| `fact_resultat_task` | équipe × exercice | 44 999 |
| `fact_competence` | équipe × exercice × compétence | 201 720 |
| `fact_connectivite` | établissement × année de relevé | 186 |

Dimensions partagées (conformes) : `dim_etablissement` (178, hiérarchie Pays › Région › Gouvernorat › Ville › Établissement),
`dim_annee` (3), `dim_equipe` (4 305), `dim_candidat` (6 902), `dim_task` (24), `dim_competence` (9, hiérarchie Catégorie SR › Sous-compétence SR › Compétence CT).
Data marts Gold : `gold_profil_etablissement`, `gold_profil_region`, `gold_priorite_etablissement`, `gold_cluster_etablissement`, `gold_qualite_controles`.

### 2.6 Power BI (8 pages, 61 mesures DAX)

| Page | Décideur | Ce qu'elle montre |
|---|---|---|
| P1 Vue nationale | Responsable national | KPI, score par région (exploration → gouvernorat → établissement), distribution, établissements à accompagner, top / flop 10 |
| P2 Mon établissement | Directeur | comparaison aux établissements **similaires** (même type, même zone), compétences à renforcer, classe de priorité, groupe K-Means |
| P3 Exercices | Expert pédagogique | taux de réussite par exercice, carte de chaleur exercice × région, établissements en difficulté |
| P4 Compétences | Expert pédagogique | CT, SR, arbre de décomposition, carte de chaleur région × compétence, CT vs SR, profils déséquilibrés |
| P5 Environnement numérique | Transformation numérique | connectés / non connectés, couverture par région, score par type × connectivité, quadrant performance × infrastructure |
| P6 Évolution | Responsable national | connectivité 2016 vs 2017, tendance par région, **limites affichées** |
| P7 Priorités | Responsable national | classement par indice de priorité, classes, nuage K-Means |
| P8 Qualité | (jury / équipe data) | les 53 règles et leur statut |

Le rapport est un projet `.pbip` (format texte) : le modèle (TMDL), les mesures et les pages sont générés par des scripts
(`tools/dax_to_tmdl.py`, `tools/build_report.py`), donc versionnés dans Git et reproductibles.

### 2.7 Les résultats à retenir

* **Participation** : 6 864 candidats, 4 277 équipes participantes, 107 établissements. Score moyen 212 / 480 (une équipe passe au plus 12 des 24 exercices), médiane 215.
* **Régions** : Nord-Est 224,5 → Sud-Ouest 150,7 (74 points d'écart).
* **Effet du niveau scolaire** : lycée 240, collège 233, primaire 169. Le **Grand Tunis** paraît faible (173,8) parce que 47 % de ses équipes viennent du primaire, et ses écoles primaires sont les plus faibles du pays (142) ; ses collèges (226) sont au niveau national.
* **Exercices** : Poésie (16 %, 70 % des équipes à 0) et Tas de graines (17 %, 61 % à 0) sont les plus difficiles ; Différence de taille le mieux réussi (80 %).
* **Compétences** : Decomposition la plus faible (45,2 %), Abstraction & modeling la meilleure (52,5 %). SR : Data analysis la plus faible (47,8 %). 23 établissements ont un profil déséquilibré.
* **Connectivité** : +23 points pour les bien connectés (215 vs 192), mais **seulement au collège (238 vs 172) et au lycée (254 vs 175)** ; l'écart s'inverse au primaire et au préparatoire.
* **Évolution** : la baisse 2016 → 2017 de la bonne connectivité (83 % → 64 %) vient surtout du **changement d'échantillon** (66 puis 120 établissements, 9 suivis les deux années).
* **Extensions** : 3 groupes K-Means (47 performants bien connectés, 28 faibles bien connectés, 15 intermédiaires mal connectés), silhouette 0,599 ; 18 établissements en priorité haute, n°1 = Lycée 20 Mars Sers (Le Kef).

### 2.8 Les recommandations (une par décideur)

1. **Responsable national** : cibler les écoles primaires du Grand Tunis et les 18 établissements prioritaires, pas des régions entières.
2. **Directeurs** : se comparer aux établissements similaires (P2) et travailler leur compétence « à renforcer ».
3. **Expert pédagogique** : renforcer la décomposition et la gestion des données ; retravailler Poésie et Tas de graines.
4. **Transformation numérique** : équiper en priorité les collèges et lycées mal connectés (écart de 66 points) ; compléter les statuts inconnus.
5. **Prochaine campagne** : collecter scores et connectivité la même année, avec un identifiant officiel d'établissement.

---

## 3. Qui présente quoi (proposition, environ 20 min)

| Partie | Diapositives | Qui |
|---|---|---|
| Contexte, problématique, décideurs | 1-2 | Maryem |
| Données sales et qualité | 3, 6 | Amine |
| Architecture et modèle | 4-5 | Amine |
| Résultats nationaux, exercices, compétences | 7-10 | Amine |
| Connectivité, évolution | 11-12 | Maryem (elle a fait le Silver connectivité) |
| Extensions : clustering (Maryem) et priorité (Amine) | 13 | les deux |
| Démo Power BI | 14-19 | Amine (P1, P2, P3) puis Maryem (P5, P7) |
| Difficultés, recommandations, conclusion | 20-22 | Maryem |

Chacun doit pouvoir répondre sur **toutes** les parties : le jury interroge souvent la personne qui n'a pas présenté.

**Démo (3-4 min)** : P1 filtrer une région, clic droit → Explorer jusqu'à un établissement ; P2 choisir Lycee 20 Mars Sers Kef ;
P5 le quadrant ; P7 la liste des priorités. **Plan B** : les captures des diapositives 15-19.

---

## 4. Questions probables du jury

### Modélisation

#### Pourquoi une constellation et pas une seule table de faits ?

Parce que les besoins sont à quatre grains différents : équipe, équipe × exercice, équipe × exercice × compétence,
établissement × année. Une seule table obligerait à répéter le score d'une équipe sur ses exercices : une somme serait
multipliée par 12. Et la connectivité ne concerne pas les équipes. Les dimensions sont **partagées** (conformes),
d'où la constellation.

#### Pourquoi le grain équipe et pas candidat (le grain de la source) ?

Les deux membres d'une équipe ont toujours le même score (vérifié sur 27 187 paires) : le résultat appartient à l'équipe.
Au grain candidat, un binôme pèserait deux fois plus qu'un candidat seul dans les moyennes. Le nombre de candidats reste
disponible (`nb_candidats`, `dim_candidat`).

#### Étoile ou flocon ? Pourquoi ?

Étoile : les hiérarchies sont dénormalisées dans leur dimension (région, gouvernorat, ville dans `dim_etablissement`).
Moins de jointures, et le moteur de Power BI (VertiPaq) est optimisé pour l'étoile.

#### Pourquoi des clés de substitution, et pourquoi xxhash64 ?

Les clés naturelles sont longues ou sales (noms d'établissements). Le hachage de la clé naturelle donne une clé **stable** :
on peut recharger les tables sans séquence à maintenir et les clés ne changent pas d'une exécution à l'autre.

#### Comment gérez-vous l'historique de la connectivité (SCD) ?

Deux niveaux : le **dernier état connu** est un attribut SCD type 1 de `dim_etablissement` (pour filtrer les performances
2018), et l'**historique** complet est dans `fact_connectivite` (pour comparer 2016 et 2017).

#### Pourquoi ne pas relier équipe et établissement dans Power BI ?

Les faits portent déjà la clé établissement. Une relation équipe → établissement créerait un deuxième chemin de filtrage
entre les mêmes tables, donc une ambiguïté. On garde une étoile pure : les dimensions ne sont reliées qu'aux faits.
Les tables Gold d'une ligne par établissement (priorité, cluster) filtrent dans les deux sens, comme un prolongement de la dimension.

### Données et qualité

#### Comment avez-vous rapproché les établissements des deux fichiers ?

Clé normalisée (minuscules, sans accents, espaces simples) + table d'alias **validée à la main** + contrôle par code postal.
Exemple : « Ebn / Ibn Khouldoun Bouhlel » ont presque le même nom mais deux villes et deux codes postaux → on **n'a pas fusionné**.
Résultat : 106 / 107 établissements des scores reliés à leur connectivité ; le seul manquant (College Pilote Sidi Bouzid)
a été refusé exprès (un collège n'est pas un lycée).

#### Pourquoi garder les identifiants tronqués par Excel ?

On a vérifié qu'il n'y avait aucune collision (deux candidats distincts devenus identiques). Les supprimer fausserait les
effectifs ; ils sont donc conservés et signalés par `id_tronque`.

#### Comment prouvez-vous que vos chiffres sont justes ?

53 règles de qualité automatisées (complétude, unicité, validité, cohérence, intégrité référentielle, réconciliation),
rejouées à chaque exécution et visibles dans `gold_qualite_controles` et sur la page P8 : 53 / 53 OK. La réconciliation
la plus forte : nos points recalculés sont identiques au second fichier pour les 6 902 candidats.

#### Pourquoi 4 277 équipes et pas 4 305 ?

28 équipes inscrites n'ont donné aucune réponse. Elles restent dans le modèle (`a_participe = faux`) mais sont exclues des
moyennes, sinon elles tireraient les scores vers 0. « Inscrits » n'est pas « évalués ».

### Indicateurs et DAX

#### Pourquoi Σ points obtenus / Σ points possibles et pas la moyenne des taux ?

Un exercice qui mobilise à peine une compétence ne doit pas peser autant qu'un exercice qui la mobilise fortement. En sommant
avant de diviser, chaque exercice pèse selon son poids dans la compétence. La moyenne des taux donnerait le même poids à tous.

#### Comment définissez-vous les « établissements similaires » ?

Même type d'établissement et même zone (rurale / urbaine), en excluant l'établissement choisi. Comparer un lycée urbain à une
école primaire rurale n'aurait pas de sens : le niveau scolaire explique une grande partie des écarts.

#### Qu'est-ce qu'un profil déséquilibré ?

Coefficient de variation (écart-type / moyenne) des 9 taux CT d'un établissement, dans le quartile supérieur (seuil 0,125)
→ 23 établissements. Le coefficient de variation mesure l'écart entre compétences indépendamment du niveau.

#### Pourquoi un minimum de 5 équipes pour classer un établissement ?

En dessous, la moyenne est trop instable : une seule équipe faible suffit à classer l'établissement en priorité. Les
17 établissements concernés apparaissent comme « Non classé (faible effectif) ».

### Analyse

#### La connectivité améliore-t-elle les résultats ?

On observe une **association**, pas une causalité : +23 points en moyenne, mais seulement au collège et au lycée ; au primaire
l'écart s'inverse. La connectivité date de 2016-2017, les scores de 2018, et le niveau scolaire est un facteur de confusion.
Le groupe K-Means « faibles mais bien connectés » (28 établissements) montre qu'équiper ne suffit pas.

#### Pourquoi l'effet s'inverse-t-il au primaire ?

Peu d'écoles primaires sont mal connectées, donc la moyenne « mauvaise connectivité » repose sur peu d'établissements et
d'autres facteurs (zone, établissement privé, taille) pèsent davantage. Nous ne l'interprétons pas comme un effet négatif de la connectivité. C'est pour cela qu'on recommande
de cibler la connectivité des collèges et lycées.

#### Pourquoi n'y a-t-il pas d'évolution des performances ?

Les données ne contiennent qu'une campagne de scores (2018). On a préféré l'afficher clairement (page P6) plutôt qu'une fausse
tendance. Pour la connectivité, 2016 et 2017 portent surtout sur des établissements différents (9 suivis les deux années) :
la baisse apparente vient du changement d'échantillon.

#### CT et SR divergent-ils ? (extension 1)

Très peu (écart moyen inférieur à 1 point), car les sous-compétences SR sont des regroupements des compétences CT. Mais
Data analysis est la plus faible en SR, ce qui rejoint la faiblesse en Data management côté CT.

### Extensions

#### Comment avez-vous choisi K = 3 ?

Score de silhouette pour K de 2 à 7 : le meilleur est K = 3 (0,599). Et 3 groupes restent lisibles et actionnables pour
un décideur. Variables standardisées (sinon le score, sur 480, écraserait les taux entre 0 et 1) ; 90 établissements fiables
(au moins 5 équipes).

#### Comment est construit l'indice de priorité ? Pourquoi ces poids ?

Normalisation min-max puis 0,5 × faiblesse de réussite + 0,3 × faiblesse de la compétence la plus faible + 0,2 × mauvaise
connectivité. Classe Haute = top 20 %. Les poids sont un **choix explicite et assumé** : la performance d'abord, puis la
compétence (levier pédagogique), puis l'infrastructure (levier plus lent). Ils sont paramétrables et à valider avec les décideurs.

### Technique et organisation

#### Pourquoi l'architecture médaillon ?

Traçabilité (le brut reste intact), rejouabilité (chaque couche se reconstruit depuis la précédente), séparation des rôles
(ingestion, nettoyage, modélisation). Si une règle de nettoyage change, on relance Silver et Gold sans réimporter.

#### Pourquoi tout en string en Bronze ?

Pour ne rien perdre : un identifiant à 18 chiffres lu en double perd ses derniers chiffres (exactement ce qu'Excel a fait).
Le typage se fait en Silver, où il est contrôlé.

#### Quelles difficultés avec Databricks Free Edition ?

Calcul serverless : pas de `.cache()`, mode ANSI (division par zéro = erreur, d'où des divisions protégées), quotas limités.
On a aussi un exécuteur local (`tools/run_local.py`, PySpark) pour tester sans Databricks.

#### Comment avez-vous travaillé en équipe ?

Dépôt GitHub, une branche par tâche, pull request relue par l'autre membre (ex. : la PR de Maryem sur la connectivité et le
clustering, corrigée après relecture). Répartition dans `docs/TEAM_SPLIT.md`.

#### Que feriez-vous avec plus de temps ?

Intégrer une seconde campagne de scores pour mesurer l'évolution ; un identifiant officiel d'établissement ; planifier le
pipeline (Databricks Jobs) ; publier le rapport sur le service Power BI avec sécurité par ligne (un directeur ne voit que son établissement).

---

## 5. Pièges à éviter à l'oral

* Ne pas dire « la connectivité **cause** de meilleurs résultats » : dire « est **associée** à ».
* Ne pas dire « les performances baissent entre 2016 et 2017 » : il n'y a qu'une année de scores.
* Ne pas confondre 4 305 équipes (inscrites) et 4 277 (participantes), 123 établissements à connexion inconnue (dernier état) et 131 relevés inconnus (toutes années).
* Le score d'une équipe est sur **480** (au plus 12 exercices sur 40 points, selon le niveau), pas sur 100 ni sur 960.
