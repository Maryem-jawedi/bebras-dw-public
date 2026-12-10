"""Génère docs/dictionnaire_donnees.md à partir des tables Gold (local_out/*.parquet).

Usage : python tools/gen_dictionnaire.py   (après tools/run_local.py sur les notebooks 01 -> 06)
Types, nombre de lignes, valeurs nulles et exemples viennent des données réelles ; les descriptions de DESC.
"""
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "local_out"

TABLES = ["dim_annee", "dim_etablissement", "dim_equipe", "dim_candidat", "dim_task", "dim_competence",
          "fact_participation_equipe", "fact_resultat_task", "fact_competence", "fact_connectivite",
          "gold_profil_etablissement", "gold_priorite_etablissement", "gold_cluster_etablissement",
          "gold_profil_region", "gold_qualite_controles"]

TABLE_DESC = {
    "dim_annee": "Dimension temps (granularité année) : 2016-2017 relevés de connectivité, 2018 campagne de scores.",
    "dim_etablissement": "Référentiel unifié des établissements (scores ∪ connectivité). Hiérarchie Pays › Région › Gouvernorat › Ville › Établissement. Connectivité = dernière année connue (SCD 1).",
    "dim_equipe": "Équipes de 1 ou 2 candidats.",
    "dim_candidat": "Candidats (identifiant technique uniquement, aucune donnée personnelle).",
    "dim_task": "Exercices BEBRAS/CASTOR 2018.",
    "dim_competence": "Compétences de pensée informatique (CT) et rattachement au raisonnement scientifique (SR).",
    "fact_participation_equipe": "Fait – grain : 1 équipe. Participation et score total.",
    "fact_resultat_task": "Fait – grain : équipe × exercice. Les membres d'une équipe ont le même score.",
    "fact_competence": "Fait – grain : équipe × exercice × compétence (seulement les compétences mobilisées par l'exercice).",
    "fact_connectivite": "Fait – grain : établissement × année de relevé.",
    "gold_profil_etablissement": "Agrégat – profil de performance et de compétences par établissement ayant des scores.",
    "gold_priorite_etablissement": "Agrégat – extension 3 : indice composite de priorité d'intervention.",
    "gold_cluster_etablissement": "Agrégat – extension 2 : segment K-Means de l'établissement.",
    "gold_profil_region": "Agrégat – performance × infrastructure par gouvernorat (quadrants).",
    "gold_qualite_controles": "Journal des règles qualité exécutées dans toutes les couches.",
}

DESC = {
    "annee_sk": "Clé de l'année (= année)", "annee": "Année", "libelle": "Libellé de la campagne",
    "a_scores": "Vrai si des scores existent pour cette année / cet établissement",
    "a_connectivite": "Vrai si un relevé de connectivité existe",
    "etablissement_sk": "Clé de substitution établissement = xxhash64(etab_nk)",
    "etab_nk": "Clé naturelle : nom normalisé canonique | gouvernorat",
    "nom_etablissement": "Nom d'affichage", "type_etablissement": "Déduit du nom : Lycée, Collège, École primaire, École préparatoire, Autre/privé",
    "est_pilote": "Établissement pilote (nom contient « pilote »)", "ville": "Ville normalisée (référentiel)",
    "gouvernorat": "Gouvernorat dérivé de la ville (référentiel)", "region": "Région économique (7 régions)",
    "pays": "Pays (Tunisie)", "code_postal": "Code postal (source scores)", "latitude": "Latitude du chef-lieu du gouvernorat",
    "longitude": "Longitude du chef-lieu du gouvernorat", "zone": "Rurale / Urbaine (qualification)",
    "connexion": "Connecté / Non connecté / Inconnu", "meilleure_couverture": "Meilleure technologie mobile citée : 4G > 3G > 2G",
    "etat_connectivite": "Règle métier : connecté → Bonne ; sinon 4G → Bonne ; sinon Mauvaise",
    "annee_connectivite": "Année du dernier relevé de connectivité", "equipe_sk": "Clé de substitution équipe = xxhash64(id_equipe)",
    "id_equipe": "Identifiant source de l'équipe", "num_equipe": "Code source num_equipe (sémantique non documentée, conservé tel quel)",
    "nombre_membres": "Nombre de candidats dans l'équipe (1 ou 2)", "taille_equipe": "Individuel / Binôme",
    "a_participe": "Vrai si au moins un exercice est renseigné", "id_tronque": "ID abîmé par Excel (notation scientifique) – sans collision",
    "ecart_total_signale": "Total officiel ≠ somme des exercices", "candidat_sk": "Clé de substitution candidat",
    "id_candidat": "Identifiant source du candidat", "task_sk": "Clé de substitution exercice", "exercice": "Nom de l'exercice",
    "score_max_reference": "Barème maximal (40)", "score_max_observe": "Meilleur score observé",
    "nb_competences": "Nombre de compétences mobilisées", "a_competences": "Vrai si l'exercice est rattaché à des compétences",
    "competence_sk": "Clé de substitution compétence", "competence_cle": "Clé technique (snake_case)",
    "competence": "Compétence de pensée informatique (CT)", "categorie_sr": "Catégorie de raisonnement scientifique",
    "sous_competence_sr": "Sous-compétence de raisonnement scientifique", "ordre": "Ordre d'affichage (colonne source)",
    "score_total": "Score total officiel de l'équipe", "score_total_calcule": "Somme des scores d'exercices",
    "nb_tasks": "Nombre d'exercices réalisés", "nb_candidats": "Nombre de candidats de l'équipe",
    "tranche_score": "Tranche de 100 points", "score_max_possible": "nb_tasks × 40", "score": "Score obtenu à l'exercice",
    "score_max": "Barème de l'exercice (40)", "est_reussite_totale": "1 si score = 40", "est_echec": "1 si score ≤ 0",
    "points_obtenus": "Points de compétence obtenus (= score × poids)", "points_possibles": "Points possibles (= 40 × poids)",
    "est_connecte": "1 si connecté", "est_non_connecte": "1 si non connecté", "a_4g": "1 si couverture 4G",
    "est_bonne_connectivite": "1 si état de connectivité = Bonne", "nb_lignes_source": "Lignes sources fusionnées (doublons)",
    "nb_equipes": "Nombre d'équipes", "score_moyen_equipe": "Score total moyen par équipe",
    "taux_reussite": "Σ scores / Σ barèmes", "pct_exercices_echoues": "Part des exercices à 0",
    "indice_ct": "Moyenne des 9 taux de maîtrise CT", "ecart_type_ct": "Écart-type des 9 taux CT",
    "taux_ct_min": "Taux de la compétence la plus faible", "competence_la_plus_faible": "Compétence CT la moins maîtrisée",
    "indice_sr": "Moyenne des taux par catégorie SR", "categorie_sr_la_plus_faible": "Catégorie SR la moins maîtrisée",
    "coef_variation_ct": "Écart-type / moyenne des taux CT (déséquilibre)", "ecart_ct_sr": "indice_ct − indice_sr",
    "effectif_fiable": "Assez d'équipes pour une moyenne stable", "profil_desequilibre": "Coefficient de variation ≥ Q3",
    "indice_priorite": "0.5×(1−perf) + 0.3×(1−compétence min) + 0.2×connectivité mauvaise (normalisés)",
    "rang_priorite": "Rang (1 = plus prioritaire)", "classe_priorite": "Haute (top 20 %) / Moyenne / Faible / Non classé",
    "cluster": "Numéro de segment K-Means", "libelle_cluster": "Interprétation du segment",
    "nb_etab_releves": "Établissements avec relevé de connectivité", "pct_bonne_connectivite": "Part à bonne connectivité",
    "pct_4g": "Part couverte en 4G", "faible_performance": "Score < moyenne nationale",
    "faible_infrastructure": "Bonne connectivité < moyenne nationale", "quadrant": "Croisement performance × infrastructure",
    "regle": "Règle qualité", "table_cible": "Table contrôlée", "statut": "OK / KO", "valeur": "Valeur mesurée",
    "detail": "Commentaire", "notebook": "Notebook ayant exécuté la règle", "controle_le": "Horodatage",
}


def exemple(s: pd.Series) -> str:
    v = s.dropna()
    if v.empty:
        return ""
    x = v.iloc[len(v) // 2]
    x = f"{x:.3f}" if isinstance(x, float) else str(x)
    return x[:40].replace("|", "/")


def main():
    lines = ["# Dictionnaire des données – couche Gold", "",
             "_Généré automatiquement par `tools/gen_dictionnaire.py` à partir des tables réelles._", ""]
    for t in TABLES:
        p = OUT / f"{t}.parquet"
        if not p.exists():
            lines += [f"## `{t}`", "", "_table absente (notebook non exécuté)_", ""]
            continue
        df = pd.read_parquet(p)
        lines += [f"## `{t}`", "", f"{TABLE_DESC.get(t, '')} — **{len(df):,} lignes**".replace(",", " "), "",
                  "| Colonne | Type | Nulls | Exemple | Description |", "|---|---|---|---|---|"]
        for c in df.columns:
            if c.startswith("ct_") or c.startswith("sr_"):
                d = ("Taux de maîtrise CT : " if c.startswith("ct_") else "Taux de maîtrise SR : ") + c[3:].replace("_", " ")
            else:
                d = DESC.get(c, "")
            lines.append(f"| `{c}` | {df[c].dtype} | {int(df[c].isna().sum())} | {exemple(df[c])} | {d} |")
        lines.append("")
    (ROOT / "docs" / "dictionnaire_donnees.md").write_text("\n".join(lines), encoding="utf-8")
    print("docs/dictionnaire_donnees.md écrit")


if __name__ == "__main__":
    main()
