# Dictionnaire des données – couche Gold

_Généré automatiquement par `tools/gen_dictionnaire.py` à partir des tables réelles._

## `dim_annee`

Dimension temps (granularité année) : 2016-2017 relevés de connectivité  2018 campagne de scores. — **3 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `annee_sk` | int32 | 0 | 2017 | Clé de l'année (= année) |
| `annee` | int32 | 0 | 2017 | Année |
| `libelle` | str | 0 | Campagne 2017 | Libellé de la campagne |
| `a_scores` | bool | 0 | False | Vrai si des scores existent pour cette année / cet établissement |
| `a_connectivite` | bool | 0 | True | Vrai si un relevé de connectivité existe |

## `dim_etablissement`

Référentiel unifié des établissements (scores ∪ connectivité). Hiérarchie Pays › Région › Gouvernorat › Ville › Établissement. Connectivité = dernière année connue (SCD 1). — **178 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `etablissement_sk` | int64 | 0 | 8420009379737967962 | Clé de substitution établissement = xxhash64(etab_nk) |
| `etab_nk` | str | 0 | international private school mahdia / ma | Clé naturelle : nom normalisé canonique | gouvernorat |
| `nom_etablissement` | str | 0 | International Private School Mahdia | Nom d'affichage |
| `type_etablissement` | str | 0 | Autre / privé | Déduit du nom : Lycée, Collège, École primaire, École préparatoire, Autre/privé |
| `est_pilote` | bool | 0 | False | Établissement pilote (nom contient « pilote ») |
| `ville` | str | 0 | Mahdia | Ville normalisée (référentiel) |
| `gouvernorat` | str | 0 | Mahdia | Gouvernorat dérivé de la ville (référentiel) |
| `region` | str | 0 | Centre-Est | Région économique (7 régions) |
| `pays` | str | 0 | Tunisie | Pays (Tunisie) |
| `code_postal` | str | 71 | 2200 | Code postal (source scores) |
| `latitude` | float64 | 0 | 35.505 | Latitude du chef-lieu du gouvernorat |
| `longitude` | float64 | 0 | 11.062 | Longitude du chef-lieu du gouvernorat |
| `zone` | str | 0 | Urbaine | Rurale / Urbaine (qualification) |
| `connexion` | str | 0 | Inconnu | Connecté / Non connecté / Inconnu |
| `meilleure_couverture` | str | 0 | 4G | Meilleure technologie mobile citée : 4G > 3G > 2G |
| `etat_connectivite` | str | 0 | Bonne | Règle métier : connecté → Bonne ; sinon 4G → Bonne ; sinon Mauvaise |
| `annee_connectivite` | float64 | 1 | 2017.000 | Année du dernier relevé de connectivité |
| `a_scores` | bool | 0 | False | Vrai si des scores existent pour cette année / cet établissement |
| `a_connectivite` | bool | 0 | True | Vrai si un relevé de connectivité existe |

## `dim_equipe`

Équipes de 1 ou 2 candidats. — **4 305 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `equipe_sk` | int64 | 0 | -9056202014008889484 | Clé de substitution équipe = xxhash64(id_equipe) |
| `id_equipe` | str | 0 | 929171525171579280 | Identifiant source de l'équipe |
| `num_equipe` | int32 | 0 | 6 | Code source num_equipe (sémantique non documentée, conservé tel quel) |
| `nombre_membres` | int32 | 0 | 2 | Nombre de candidats dans l'équipe (1 ou 2) |
| `taille_equipe` | str | 0 | Binôme | Individuel / Binôme |
| `etablissement_sk` | int64 | 0 | -5259623698066900302 | Clé de substitution établissement = xxhash64(etab_nk) |
| `a_participe` | bool | 0 | True | Vrai si au moins un exercice est renseigné |
| `id_tronque` | bool | 0 | False | ID abîmé par Excel (notation scientifique) – sans collision |
| `ecart_total_signale` | object | 17 | False | Total officiel ≠ somme des exercices |

## `dim_candidat`

Candidats (identifiant technique uniquement  aucune donnée personnelle). — **6 902 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `candidat_sk` | int64 | 0 | -4961833431838129579 | Clé de substitution candidat |
| `id_candidat` | str | 0 | 835468798436198883 | Identifiant source du candidat |
| `equipe_sk` | int64 | 0 | -7174194325616684292 | Clé de substitution équipe = xxhash64(id_equipe) |
| `etablissement_sk` | int64 | 0 | -4703729443598763938 | Clé de substitution établissement = xxhash64(etab_nk) |
| `a_participe` | bool | 0 | True | Vrai si au moins un exercice est renseigné |
| `id_tronque` | bool | 0 | False | ID abîmé par Excel (notation scientifique) – sans collision |

## `dim_task`

Exercices BEBRAS/CASTOR 2018. — **24 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `task_sk` | int64 | 0 | -3088390610507643794 | Clé de substitution exercice |
| `exercice` | str | 0 | Immeuble eclaire | Nom de l'exercice |
| `score_max_reference` | float64 | 0 | 40.000 | Barème maximal (40) |
| `score_max_observe` | float64 | 0 | 40.000 | Meilleur score observé |
| `nb_competences` | int64 | 0 | 5 | Nombre de compétences mobilisées |
| `a_competences` | bool | 0 | True | Vrai si l'exercice est rattaché à des compétences |

## `dim_competence`

Compétences de pensée informatique (CT) et rattachement au raisonnement scientifique (SR). — **9 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `competence_sk` | int64 | 0 | -7250682876813168990 | Clé de substitution compétence |
| `competence_cle` | str | 0 | evaluating | Clé technique (snake_case) |
| `competence` | str | 0 | Evaluating | Compétence de pensée informatique (CT) |
| `categorie_sr` | str | 0 | Hypothetico-deductive reasoning | Catégorie de raisonnement scientifique |
| `sous_competence_sr` | str | 0 | Inference | Sous-compétence de raisonnement scientifique |
| `ordre` | int32 | 0 | 5 | Ordre d'affichage (colonne source) |

## `fact_participation_equipe`

Fait – grain : 1 équipe. Participation et score total. — **4 305 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `equipe_sk` | int64 | 0 | -9056202014008889484 | Clé de substitution équipe = xxhash64(id_equipe) |
| `etablissement_sk` | int64 | 0 | -5259623698066900302 | Clé de substitution établissement = xxhash64(etab_nk) |
| `annee_sk` | int32 | 0 | 2018 | Clé de l'année (= année) |
| `score_total` | float64 | 17 | 110.000 | Score total officiel de l'équipe |
| `score_total_calcule` | float64 | 0 | 110.000 | Somme des scores d'exercices |
| `nb_tasks` | int64 | 0 | 8 | Nombre d'exercices réalisés |
| `nb_candidats` | int64 | 0 | 2 | Nombre de candidats de l'équipe |
| `tranche_score` | str | 17 | 100-199 | Tranche de 100 points |
| `a_participe` | bool | 0 | True | Vrai si au moins un exercice est renseigné |
| `score_max_possible` | float64 | 0 | 320.000 | nb_tasks × 40 |

## `fact_resultat_task`

Fait – grain : équipe × exercice. Les membres d'une équipe ont le même score. — **44 999 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `equipe_sk` | int64 | 0 | -9113146362997567 | Clé de substitution équipe = xxhash64(id_equipe) |
| `task_sk` | int64 | 0 | -1068178925075583365 | Clé de substitution exercice |
| `etablissement_sk` | int64 | 0 | 548492109626123230 | Clé de substitution établissement = xxhash64(etab_nk) |
| `annee_sk` | int32 | 0 | 2018 | Clé de l'année (= année) |
| `score` | float64 | 0 | 20.000 | Score obtenu à l'exercice |
| `score_max` | float64 | 0 | 40.000 | Barème de l'exercice (40) |
| `est_reussite_totale` | int32 | 0 | 0 | 1 si score = 40 |
| `est_echec` | int32 | 0 | 0 | 1 si score ≤ 0 |

## `fact_competence`

Fait – grain : équipe × exercice × compétence (seulement les compétences mobilisées par l'exercice). — **201 720 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `equipe_sk` | int64 | 0 | -2465746414006208403 | Clé de substitution équipe = xxhash64(id_equipe) |
| `task_sk` | int64 | 0 | -2844310834466127245 | Clé de substitution exercice |
| `competence_sk` | int64 | 0 | -266344520309959828 | Clé de substitution compétence |
| `points_obtenus` | float64 | 0 | 6.000 | Points de compétence obtenus (= score × poids) |
| `points_possibles` | float64 | 0 | 12.000 | Points possibles (= 40 × poids) |
| `etablissement_sk` | int64 | 0 | -5809407216058527381 | Clé de substitution établissement = xxhash64(etab_nk) |
| `annee_sk` | int32 | 0 | 2018 | Clé de l'année (= année) |

## `fact_connectivite`

Fait – grain : établissement × année de relevé. — **186 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `etablissement_sk` | int64 | 0 | -6260926270527136464 | Clé de substitution établissement = xxhash64(etab_nk) |
| `annee_sk` | int32 | 0 | 2017 | Clé de l'année (= année) |
| `zone` | str | 0 | Urbaine | Rurale / Urbaine (qualification) |
| `connexion` | str | 0 | Inconnu | Connecté / Non connecté / Inconnu |
| `meilleure_couverture` | str | 0 | 4G | Meilleure technologie mobile citée : 4G > 3G > 2G |
| `etat_connectivite` | str | 0 | Bonne | Règle métier : connecté → Bonne ; sinon 4G → Bonne ; sinon Mauvaise |
| `est_connecte` | int32 | 0 | 0 | 1 si connecté |
| `est_non_connecte` | int32 | 0 | 0 | 1 si non connecté |
| `a_4g` | int32 | 0 | 1 | 1 si couverture 4G |
| `est_bonne_connectivite` | int32 | 0 | 1 | 1 si état de connectivité = Bonne |
| `nb_lignes_source` | int64 | 0 | 2 | Lignes sources fusionnées (doublons) |

## `gold_profil_etablissement`

Agrégat – profil de performance et de compétences par établissement ayant des scores. — **107 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `etablissement_sk` | int64 | 0 | 871747512509925447 | Clé de substitution établissement = xxhash64(etab_nk) |
| `nb_equipes` | int64 | 0 | 30 | Nombre d'équipes |
| `nb_candidats` | int64 | 0 | 58 | Nombre de candidats de l'équipe |
| `score_moyen_equipe` | float64 | 0 | 202.967 | Score total moyen par équipe |
| `taux_reussite` | float64 | 0 | 0.459 | Σ scores / Σ barèmes |
| `pct_exercices_echoues` | float64 | 0 | 0.217 | Part des exercices à 0 |
| `indice_ct` | float64 | 0 | 0.454 | Moyenne des 9 taux de maîtrise CT |
| `ecart_type_ct` | float64 | 0 | 0.046 | Écart-type des 9 taux CT |
| `taux_ct_min` | float64 | 0 | 0.349 | Taux de la compétence la plus faible |
| `competence_la_plus_faible` | str | 0 | Decomposition | Compétence CT la moins maîtrisée |
| `indice_sr` | float64 | 0 | 0.455 | Moyenne des taux par catégorie SR |
| `categorie_sr_la_plus_faible` | str | 0 | Data analysis | Catégorie SR la moins maîtrisée |
| `ct_abstraction_and_modeling` | float64 | 1 | 0.468 | Taux de maîtrise CT : abstraction and modeling |
| `ct_data_management_processing` | float64 | 0 | 0.410 | Taux de maîtrise CT : data management processing |
| `ct_data_management_representation` | float64 | 1 | 0.514 | Taux de maîtrise CT : data management representation |
| `ct_decomposition` | float64 | 0 | 0.349 | Taux de maîtrise CT : decomposition |
| `ct_evaluating` | float64 | 0 | 0.470 | Taux de maîtrise CT : evaluating |
| `ct_heuristic_reasoning` | float64 | 0 | 0.470 | Taux de maîtrise CT : heuristic reasoning |
| `ct_hypothesis_generation` | float64 | 0 | 0.514 | Taux de maîtrise CT : hypothesis generation |
| `ct_recursive` | float64 | 0 | 0.440 | Taux de maîtrise CT : recursive |
| `ct_reformulating_problem` | float64 | 1 | 0.500 | Taux de maîtrise CT : reformulating problem |
| `sr_data_analysis` | float64 | 0 | 0.434 | Taux de maîtrise SR : data analysis |
| `sr_experimental_design` | float64 | 0 | 0.435 | Taux de maîtrise SR : experimental design |
| `sr_hypothetico_deductive_reasoning` | float64 | 0 | 0.481 | Taux de maîtrise SR : hypothetico deductive reasoning |
| `sr_quantitative` | float64 | 0 | 0.470 | Taux de maîtrise SR : quantitative |
| `nom_etablissement` | str | 0 | Sarah School | Nom d'affichage |
| `type_etablissement` | str | 0 | Autre / privé | Déduit du nom : Lycée, Collège, École primaire, École préparatoire, Autre/privé |
| `gouvernorat` | str | 0 | Nabeul | Gouvernorat dérivé de la ville (référentiel) |
| `region` | str | 0 | Nord-Est | Région économique (7 régions) |
| `zone` | str | 0 | Rurale | Rurale / Urbaine (qualification) |
| `etat_connectivite` | str | 0 | Mauvaise | Règle métier : connecté → Bonne ; sinon 4G → Bonne ; sinon Mauvaise |
| `meilleure_couverture` | str | 0 | 2G | Meilleure technologie mobile citée : 4G > 3G > 2G |
| `connexion` | str | 0 | Inconnu | Connecté / Non connecté / Inconnu |
| `coef_variation_ct` | float64 | 0 | 0.102 | Écart-type / moyenne des taux CT (déséquilibre) |
| `ecart_ct_sr` | float64 | 0 | -0.001 | indice_ct − indice_sr |
| `effectif_fiable` | bool | 0 | True | Assez d'équipes pour une moyenne stable |
| `profil_desequilibre` | bool | 0 | False | Coefficient de variation ≥ Q3 |

## `gold_priorite_etablissement`

Agrégat – extension 3 : indice composite de priorité d'intervention. — **107 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `etablissement_sk` | int64 | 0 | 871747512509925447 | Clé de substitution établissement = xxhash64(etab_nk) |
| `nom_etablissement` | str | 0 | Sarah School | Nom d'affichage |
| `gouvernorat` | str | 0 | Nabeul | Gouvernorat dérivé de la ville (référentiel) |
| `region` | str | 0 | Nord-Est | Région économique (7 régions) |
| `nb_equipes` | int64 | 0 | 30 | Nombre d'équipes |
| `taux_reussite` | float64 | 0 | 0.459 | Σ scores / Σ barèmes |
| `taux_ct_min` | float64 | 0 | 0.349 | Taux de la compétence la plus faible |
| `competence_la_plus_faible` | str | 0 | Decomposition | Compétence CT la moins maîtrisée |
| `etat_connectivite` | str | 0 | Mauvaise | Règle métier : connecté → Bonne ; sinon 4G → Bonne ; sinon Mauvaise |
| `indice_priorite` | float64 | 17 | 0.676 | 0.5×(1−perf) + 0.3×(1−compétence min) + 0.2×connectivité mauvaise (normalisés) |
| `rang_priorite` | float64 | 17 | 11.000 | Rang (1 = plus prioritaire) |
| `classe_priorite` | str | 0 | 1 - Haute | Haute (top 20 %) / Moyenne / Faible / Non classé |

## `gold_cluster_etablissement`

Agrégat – extension 2 : segment K-Means de l'établissement. — **90 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `cluster` | int32 | 0 | 0 | Numéro de segment K-Means |
| `etablissement_sk` | int64 | 0 | 1206924598244761894 | Clé de substitution établissement = xxhash64(etab_nk) |
| `libelle_cluster` | str | 0 | Performants, bien connectés | Interprétation du segment |

## `gold_profil_region`

Agrégat – performance × infrastructure par gouvernorat (quadrants). — **21 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `region` | str | 0 | Grand Tunis | Région économique (7 régions) |
| `gouvernorat` | str | 0 | Tunis | Gouvernorat dérivé de la ville (référentiel) |
| `nb_equipes` | float64 | 1 | 134.000 | Nombre d'équipes |
| `nb_candidats` | float64 | 1 | 208.000 | Nombre de candidats de l'équipe |
| `score_moyen_equipe` | float64 | 1 | 175.575 | Score total moyen par équipe |
| `nb_etab_releves` | int64 | 0 | 12 | Établissements avec relevé de connectivité |
| `pct_bonne_connectivite` | float64 | 0 | 0.917 | Part à bonne connectivité |
| `pct_4g` | float64 | 0 | 0.917 | Part couverte en 4G |
| `effectif_fiable` | bool | 0 | True | Assez d'équipes pour une moyenne stable |
| `faible_performance` | object | 1 | True | Score < moyenne nationale |
| `faible_infrastructure` | bool | 0 | False | Bonne connectivité < moyenne nationale |
| `quadrant` | str | 0 | Faible perf, bonne infra | Croisement performance × infrastructure |

## `gold_qualite_controles`

Journal des règles qualité exécutées dans toutes les couches. — **53 lignes**

| Colonne | Type | Nulls | Exemple | Description |
|---|---|---|---|---|
| `regle` | str | 0 | gouvernorat source corrigé par la ville | Règle qualité |
| `table_cible` | str | 0 | silver_connectivite_etab | Table contrôlée |
| `statut` | str | 0 | OK | OK / KO |
| `valeur` | str | 0 | 14 | Valeur mesurée |
| `detail` | str | 0 | lignes où le gouvernorat saisi contredit | Commentaire |
| `notebook` | str | 0 | 03_silver_etablissement | Notebook ayant exécuté la règle |
| `controle_le` | datetime64[us] | 0 | 2026-12-04 19:27:17.858491 | Horodatage |
