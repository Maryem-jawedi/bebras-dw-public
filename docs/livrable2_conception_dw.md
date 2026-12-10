# Livrable 2 – Conception du Data Warehouse BEBRAS

**Équipe** : Amine Essid, Maryem Jawedi — II3-GL 2026-27

> Les chiffres viennent de l'exécution réelle du pipeline. Dictionnaire complet : [`dictionnaire_donnees.md`](dictionnaire_donnees.md).

## 1. Architecture

Architecture **Lakehouse en médaillon** sur Databricks (Unity Catalog `workspace.bebras`, tables Delta), restitution Power BI.

```mermaid
flowchart LR
  subgraph Sources
    A[fichier_merged.csv<br/>72 224 lignes]
    B[Score_par_competenceFinal.csv<br/>6 902 lignes]
    C[df_couverture.csv<br/>196 lignes]
    R[Référentiels équipe<br/>villes, régions, alias]
  end
  subgraph Bronze[Bronze – brut, tout en string]
    b1[bronze_scores_task]
    b2[bronze_scores_competence<br/>bronze_mapping_ct_sr]
    b3[bronze_couverture]
    b4[bronze_ref_*]
  end
  subgraph Silver[Silver – nettoyé, typé, rapproché]
    s1[silver_resultat_task / equipe / candidat]
    s2[silver_task / task_competence / competence]
    s3[silver_couverture]
    s4[silver_etablissement<br/>silver_connectivite_etab]
  end
  subgraph Gold[Gold – constellation]
    d[dim_* ×6]
    f[fact_* ×4]
    g[gold_profil / priorite / cluster]
  end
  A --> b1 --> s1
  B --> b2 --> s2
  C --> b3 --> s3
  R --> b4 --> s4
  s1 --> s4
  s3 --> s4
  s1 & s2 & s4 --> d & f --> g --> PBI[Power BI]
```

| Couche | Rôle | Règle |
|---|---|---|
| **Bronze** | Copie fidèle des fichiers | Aucune correction ; tout en `string` (les ID à 18 chiffres perdraient des chiffres en `double`) ; colonnes d'audit `_source_file`, `_ingested_at` |
| **Silver** | Données propres et conformes | Typage, correction d'encodage, dédoublonnage, résolution des établissements, règles qualité journalisées |
| **Gold** | Modèle dimensionnel | Clés de substitution, faits additifs, contraintes PK/FK, agrégats métier |

**Pourquoi le médaillon ?** Traçabilité (on peut toujours revenir au brut), rejouabilité (chaque couche se reconstruit
depuis la précédente), séparation des responsabilités (ingestion ≠ nettoyage ≠ modélisation).

## 2. Choix du modèle : constellation de faits (galaxy schema)

Les besoins des décideurs se situent à **quatre grains différents**. Une seule table de faits obligerait à répéter
des mesures à un grain plus fin que le leur (ex. : le score total d'une équipe répété sur ses 12 exercices → sommes
multipliées par 12). On retient donc **4 tables de faits partageant des dimensions conformes** :

```mermaid
erDiagram
  dim_etablissement ||--o{ fact_participation_equipe : etablissement_sk
  dim_etablissement ||--o{ fact_resultat_task : etablissement_sk
  dim_etablissement ||--o{ fact_competence : etablissement_sk
  dim_etablissement ||--o{ fact_connectivite : etablissement_sk
  dim_annee ||--o{ fact_participation_equipe : annee_sk
  dim_annee ||--o{ fact_resultat_task : annee_sk
  dim_annee ||--o{ fact_competence : annee_sk
  dim_annee ||--o{ fact_connectivite : annee_sk
  dim_equipe ||--o{ fact_participation_equipe : equipe_sk
  dim_equipe ||--o{ fact_resultat_task : equipe_sk
  dim_equipe ||--o{ fact_competence : equipe_sk
  dim_equipe ||--o{ dim_candidat : equipe_sk
  dim_task ||--o{ fact_resultat_task : task_sk
  dim_task ||--o{ fact_competence : task_sk
  dim_competence ||--o{ fact_competence : competence_sk
```

**Étoile plutôt que flocon** : les hiérarchies (Pays › Région › Gouvernorat › Ville › Établissement ;
Catégorie SR › Sous-compétence SR › Compétence) sont **dénormalisées** dans leur dimension → moins de jointures,
modèle plus simple pour Power BI (moteur VertiPaq optimisé pour l'étoile).

**Pourquoi pas un fait au grain candidat × exercice (le grain de la source) ?** L'exploration a montré que les deux
membres d'une équipe ont **toujours** le même score (27 187 couples vérifiés) : le résultat appartient à l'équipe.
Garder le grain candidat doublerait artificiellement le poids des binômes dans les moyennes. Le nombre de candidats
reste disponible (mesure `nb_candidats` et `dim_candidat`).

## 3. Faits, grains et mesures

| Fait | Grain | Lignes | Mesures | Additivité |
|---|---|---|---|---|
| `fact_participation_equipe` | 1 équipe (campagne 2018) | 4 305 | score_total, nb_candidats, nb_tasks, score_max_possible | score : semi-additif (moyenne) ; nb_* : additif |
| `fact_resultat_task` | équipe × exercice | 44 999 | score, score_max, est_reussite_totale, est_echec | additif ; taux = Σscore/Σmax |
| `fact_competence` | équipe × exercice × compétence | 201 720 | points_obtenus, points_possibles | additif ; taux de maîtrise = Σobtenus/Σpossibles |
| `fact_connectivite` | établissement × année de relevé | 186 | est_connecte, est_non_connecte, a_4g, est_bonne_connectivite | additif (comptages) |

**Taux de maîtrise d'une compétence.** Dans la source, les points d'une compétence = score de l'exercice × un **poids
constant** propre à (exercice, compétence) (vérifié : 0 variation). On calcule donc les points *possibles* = 40 × poids,
et le taux = Σ points obtenus / Σ points possibles. C'est plus juste que la somme brute des points, qui dépend du nombre
et du type d'exercices passés.

## 4. Dimensions

| Dimension | Lignes | Clé naturelle | Attributs / hiérarchies |
|---|---|---|---|
| `dim_etablissement` | 178 | nom canonique \| gouvernorat | Pays › Région › Gouvernorat › Ville › Établissement ; type, pilote, zone, connectivité (SCD 1) |
| `dim_annee` | 3 | année | 2016, 2017 (connectivité), 2018 (scores) |
| `dim_equipe` | 4 305 | id_equipe | taille, num_equipe, participation, ID tronqué |
| `dim_candidat` | 6 902 | id_candidat | équipe, ID tronqué |
| `dim_task` | 24 | nom de l'exercice | barème, compétences associées |
| `dim_competence` | 9 | nom de la compétence | Catégorie SR › Sous-compétence SR › Compétence CT |

**Clés de substitution** : `xxhash64(clé naturelle)` → stables d'un rechargement à l'autre, sans séquence à maintenir.
**Historisation** : la connectivité courante est un attribut SCD 1 de `dim_etablissement` (pour filtrer les
performances par état de connectivité) ; l'**historique** complet est dans `fact_connectivite` (pour l'évolution 2016 → 2017).

## 5. Mapping source → cible

| Cible | Source | Transformation |
|---|---|---|
| `dim_etablissement.nom_etablissement` | merged.Etablissement / couverture.Etablissement | réparation d'encodage (`PrivÃ©`→`Privé`), clé normalisée, table d'alias, `initcap` |
| `dim_etablissement.gouvernorat` | merged.Region_etablissement / couverture.Region_etablissement | **ville → gouvernorat** via `ref_ville_gouvernorat` (le champ Gouvernorat source est faux sur 14 lignes) |
| `dim_etablissement.region` | — | `ref_gouvernorat_region` (7 régions économiques) |
| `dim_etablissement.pays` | merged.Pays | `Tunis`, `Tunise`, `Kelibia` → `Tunisie` |
| `dim_etablissement.zone` | couverture.Qualification | `rural`/`rurale` → Rurale ; `urbaine` → Urbaine ; vide → Inconnue |
| `dim_etablissement.connexion` | couverture.Connexion de l'établissement | `connecté`/`Connecté` → Connecté ; vide → Inconnu |
| `dim_etablissement.meilleure_couverture` | couverture.couverture d'internet | meilleure techno citée : `2G/3G`→3G, `4G/2G`→4G, `2G/EDG/zone blanche`→2G |
| `dim_etablissement.etat_connectivite` | dérivé | connecté → Bonne ; sinon 4G → Bonne ; sinon Mauvaise (règle du sujet) |
| `dim_competence.categorie_sr` | Score_par_competence, ligne 1 d'en-tête | propagation (cellules Excel fusionnées) |
| `dim_competence.sous_competence_sr` | Score_par_competence, ligne 2 d'en-tête | trim + majuscule initiale |
| `fact_participation_equipe.score_total` | merged.Score_Total_equipe | cast double, 1 valeur par équipe |
| `fact_resultat_task.score` | merged.Score_task | dédoublonnage équipe × exercice |
| `fact_competence.points_obtenus` | merged.[9 colonnes compétences] | dépivotage (`stack`) |
| `fact_competence.points_possibles` | dérivé | 40 × (points / score) |
| `fact_connectivite.*` | couverture | dédoublonnage établissement × année |
| — (non repris) | merged.`Unnamed: 9` (foreign/paris) | artefact d'export sans signification |
| — (contrôle) | Score_par_competenceFinal (valeurs) | réconciliation : 6 902/6 902 candidats identiques |

## 6. Règles de qualité (53 règles, journal `gold_qualite_controles`)

| Famille | Exemples de règles | Résultat |
|---|---|---|
| **Complétude** | aucune ligne perdue bronze→silver ; toutes les villes ont un gouvernorat ; région renseignée partout | OK |
| **Unicité** | 1 candidat = 1 équipe ; pas d'exercice en double ; clés `*_sk` uniques et non nulles | OK |
| **Validité** | score ≤ 40 ; 9 compétences rattachées à une catégorie SR ; état de connectivité ∈ {Bonne, Mauvaise} | OK (3 scores négatifs = pénalité, conservés et signalés) |
| **Cohérence** | membres d'une équipe : scores identiques ; poids des compétences constants ; libellés fusionnés = même code postal | OK |
| **Intégrité référentielle** | 0 orphelin pour chaque FK des faits | OK |
| **Réconciliation** | points recalculés = fichier de compétences (6 902/6 902) ; nb candidats et Σ scores identiques silver ↔ gold | OK |
| **Anomalies signalées** | 17 ID candidats / 6 ID équipes en notation scientifique (0 collision) ; 36 équipes avec total officiel ≠ Σ exercices ; 28 équipes sans réponse ; 9 doublons de connectivité fusionnés | conservées avec indicateur |

### Anomalies traitées et décision

| Anomalie | Volume | Décision | Justification |
|---|---|---|---|
| ID en notation scientifique (Excel) | 17 candidats, 6 équipes | conservés + `id_tronque` | test de collision négatif ; les supprimer fausserait les effectifs |
| Accents doublement encodés | 4 517 lignes | réparés (`encode latin-1` → `decode utf-8`) | seules les valeurs contenant `Ã` sont touchées |
| Pays = ville | 1 723 lignes | → `Tunisie` | toutes les villes citées sont tunisiennes |
| Gouvernorat de couverture incohérent avec la ville | 14 lignes | gouvernorat dérivé de la ville | référentiel validé manuellement |
| Établissements écrits différemment | 7 fusions (scores), 16 alias | table d'alias validée + contrôle code postal | rapprochement : 106/107 établissements |
| Total officiel ≠ Σ exercices | 36 équipes (0,8 %) | total officiel pour les KPI d'équipe | lignes d'exercices manquantes dans l'extraction |
| Équipes sans réponse | 28 équipes / 38 lignes | gardées, `a_participe = false`, exclues des moyennes | « candidats évalués » ≠ « inscrits » |
| Doublons de connectivité | 9 lignes | ligne la plus renseignée conservée | 3 conflits de valeurs signalés |
| Scores négatifs | 3 lignes (1 équipe, −2) | conservés, signalés | pénalité de mauvaise réponse |

## 7. Limites assumées

* Scores disponibles **uniquement pour 2018** : pas d'évolution de performance mesurable.
* Connectivité : 2016 et 2017 portent majoritairement sur des établissements différents ; **9** sont suivis les deux années.
* 1 établissement des scores (`College Pilote Sidi Bouzid`) sans donnée de connectivité (le rapprochement avec
  `Lycee Pilote Sidi Bouzid` a été **refusé** : collège ≠ lycée).
* Barème de 40 points supposé pour tous les exercices (max observé 30 pour *Points de depart*, 35 pour *Tas de graines*).
* `num_equipe` : sémantique non documentée, conservé tel quel.
