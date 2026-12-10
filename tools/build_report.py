"""Génère les 8 pages du rapport Power BI (format PBIR, dossier powerbi/work.Report) à partir de descriptions Python.

Usage :  python tools/build_report.py      (Power BI Desktop FERMÉ)
* Chaque page = une liste de visuels (type, position, champs). Les pages générées REMPLACENT toutes les pages existantes :
  après des retouches faites à la main dans Power BI, ne plus relancer le script (ou reporter les retouches ici).
* Le style (couleurs, cadres, polices) vient du thème StaticResources/RegisteredResources/BEBRAS.json.
* Page 1920 x 1080 ; marges de 20 px, gouttières de 20 px.
"""
import hashlib
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGES = ROOT / "powerbi" / "work.Report" / "definition" / "pages"
VIS_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.15.0/schema.json"
PAGE_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json"
PAGES_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.1.0/schema.json"
INK, MUTED = "#12303B", "#5B6B70"
CHARTS = {"clusteredBarChart", "clusteredColumnChart", "hundredPercentStackedBarChart"}
TABLES = {"tableEx", "pivotTable"}


def uid(*parts):
    return hashlib.md5("|".join(parts).encode()).hexdigest()[:20]


def lit(v):
    if isinstance(v, bool):
        return {"expr": {"Literal": {"Value": "true" if v else "false"}}}
    if isinstance(v, (int, float)):
        return {"expr": {"Literal": {"Value": f"{v}D"}}}
    return {"expr": {"Literal": {"Value": "'" + str(v).replace("'", "''") + "'"}}}


# ---- champs ---------------------------------------------------------------------------------------------
def M(name):
    """Mesure de la table _Mesures."""
    return {"field": {"Measure": {"Expression": {"SourceRef": {"Entity": "_Mesures"}}, "Property": name}},
            "queryRef": f"_Mesures.{name}", "nativeQueryRef": name}


def C(table, column):
    """Colonne non agrégée (axe, légende, ligne de tableau)."""
    return {"field": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}},
            "queryRef": f"{table}.{column}", "nativeQueryRef": column}


def S(table, column):
    """Colonne numérique agrégée (somme) : pour les nuages de points sur des tables à 1 ligne par entité."""
    return {"field": {"Aggregation": {"Expression": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}},
                                      "Function": 0}},
            "queryRef": f"Sum({table}.{column})", "nativeQueryRef": f"Somme de {column}"}


def A(table, column):
    """Colonne numérique agrégée (moyenne) : latitude / longitude par gouvernorat."""
    return {"field": {"Aggregation": {"Expression": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}},
                                      "Function": 1}},
            "queryRef": f"Avg({table}.{column})", "nativeQueryRef": f"Moyenne de {column}"}


def heat(measure, low="#C8553D", mid="#F6E7C8", high="#1F7A8C"):
    """Mise en forme conditionnelle « carte de chaleur » (couleur de fond) d'une mesure dans une matrice."""
    col = lambda c: {"color": {"Literal": {"Value": f"'{c}'"}}}
    rule = {"FillRule": {"Input": M(measure)["field"],
                         "FillRule": {"linearGradient3": {"min": col(low), "mid": col(mid), "max": col(high),
                                                          "nullColoringStrategy": {"strategy": {"Literal": {"Value": "'asZero'"}}}}}}}
    return {"values": [{"properties": {"backColor": {"solid": {"color": {"expr": rule}}}},
                        "selector": {"data": [{"dataViewWildcard": {"matchingOption": 1}}], "metadata": f"_Mesures.{measure}"}}]}


def colors(table, column, mapping):
    """Couleur fixe par valeur de légende (ex. 4G en sarcelle, 2G en rouge)."""
    pts = []
    for value, color in mapping.items():
        pts.append({"properties": {"fill": {"solid": {"color": {"expr": {"Literal": {"Value": f"'{color}'"}}}}}},
                    "selector": {"data": [{"scopeId": {"Comparison": {"ComparisonKind": 0,
                        "Left": {"Column": {"Expression": {"SourceRef": {"Entity": table}}, "Property": column}},
                        "Right": {"Literal": {"Value": f"'{value}'"}}}}}]}})
    return {"dataPoint": pts}


TEAL, AMBER, RED, GREY = "#1F7A8C", "#E8A33D", "#C8553D", "#B0BEC5"


def keep(table, column, values):
    """Filtre de visuel : column IN values."""
    vals = [[{"Literal": {"Value": v if isinstance(v, str) and v in ("true", "false") else "'" + v + "'"}}] for v in values]
    return {"name": uid("f", table, column, *values), "field": C(table, column)["field"], "type": "Categorical",
            "filter": {"Version": 2, "From": [{"Name": "t", "Entity": table, "Type": 0}],
                       "Where": [{"Condition": {"In": {"Expressions": [{"Column": {"Expression": {"SourceRef": {"Source": "t"}},
                                                                                   "Property": column}}],
                                                       "Values": vals}}}]}}


# ---- visuels ---------------------------------------------------------------------------------------------
def visual(page, key, vtype, x, y, w, h, roles, title=None, sort=None, objects=None, filters=None):
    query = {"queryState": {}}
    for role, fields in roles.items():
        projs = []
        for i, f in enumerate(fields):
            p = json.loads(json.dumps(f))
            if role in ("Category", "Rows") and len(fields) > 1 and vtype not in TABLES | {"decompositionTreeVisual"}:
                p["active"] = i == 0          # hiérarchie d'exploration : seul le 1er niveau est affiché au départ
            projs.append(p)
        query["queryState"][role] = {"projections": projs}
    if sort:
        field, direction = sort
        query["sortDefinition"] = {"sort": [{"field": field["field"], "direction": direction}], "isDefaultSort": True}
    objs = dict(objects or {})
    if vtype in CHARTS:
        objs.setdefault("labels", [{"properties": {"show": lit(True)}}])
    if vtype == "tableEx":
        objs.setdefault("total", [{"properties": {"totals": lit(False)}}])
    if vtype == "pivotTable":
        objs.setdefault("subTotals", [{"properties": {"rowSubtotals": lit(False), "columnSubtotals": lit(False)}}])
    v = {"visualType": vtype, "query": query, "drillFilterOtherVisuals": True}
    if objs:
        v["objects"] = objs
    if title:
        v["visualContainerObjects"] = {"title": [{"properties": {"show": lit(True), "text": lit(title)}}]}
    name = uid(page, key)
    out = {"$schema": VIS_SCHEMA, "name": name,
           "position": {"x": x, "y": y, "z": 0, "height": h, "width": w, "tabOrder": 0}, "visual": v}
    if filters:
        out["filterConfig"] = {"filters": filters}
    return name, out


def textbox(page, key, lines, x, y, w, h, size=22, bold=True, color=INK):
    """lines : une chaîne (titre) ou une liste de chaînes (un paragraphe chacune, taille réduite)."""
    if isinstance(lines, str):
        paras = [{"textRuns": [{"value": lines, "textStyle": {"fontSize": f"{size}pt", "fontWeight": "bold" if bold else "normal",
                                                                "color": color}}]}]
    else:
        paras = [{"textRuns": [{"value": t, "textStyle": {"fontSize": f"{size}pt", "fontWeight": "normal", "color": color}}]}
                 for t in lines]
    name = uid(page, key)
    return name, {"$schema": VIS_SCHEMA, "name": name,
                  "position": {"x": x, "y": y, "z": 0, "height": h, "width": w, "tabOrder": 0},
                  "visual": {"visualType": "textbox", "objects": {"general": [{"properties": {"paragraphs": paras}}]},
                             "drillFilterOtherVisuals": True}}


def header(page, title, subtitle):
    return [textbox(page, "titre", title, 20, 2, 1200, 62, size=22),
            textbox(page, "soustitre", subtitle, 20, 56, 1200, 38, size=11, bold=False, color=MUTED)]


def slicer(page, key, field, x, y, w, title, single=False):
    objects = {"data": [{"properties": {"mode": lit("Dropdown")}}],
               "header": [{"properties": {"show": lit(False)}}]}     # le titre suffit : laisse la place à la liste
    if single:
        objects["selection"] = [{"properties": {"strictSingleSelect": lit(True)}}]
    return visual(page, key, "slicer", x, y, w, 80, {"Values": [field]}, title=title, objects=objects)


def slicers(page, *specs):
    """Segments alignés à droite du titre : specs = (clé, champ, titre[, single])."""
    out, w = [], 270
    x = 1900 - len(specs) * (w + 15) + 15
    for spec in specs:
        out.append(slicer(page, spec[0], spec[1], x, 10, w, spec[2], *spec[3:]))
        x += w + 15
    return out


def cards(page, measures, y=100, h=120):
    """Rangée de cartes réparties sur toute la largeur."""
    n, gap = len(measures), 20
    w = (1880 - gap * (n - 1)) // n
    return [visual(page, f"c{i}", "card", 20 + i * (w + gap), y, w, h,
                   {"Values": [M(m) if isinstance(m, str) else m]}) for i, m in enumerate(measures)]


ETAB = "dim_etablissement"


# ---- pages -----------------------------------------------------------------------------------------------
def page_p1():
    p = "P1"
    return "P1 - Vue nationale", [
        *header(p, "Vue nationale", "Responsable national · participation et performances, BEBRAS 2018"),
        *slicers(p, ("s_region", C(ETAB, "region"), "Région"), ("s_type", C(ETAB, "type_etablissement"), "Type d'établissement")),
        *cards(p, ["Nb Candidats", "Nb Equipes", "Nb Etablissements Participants", "Score Moyen Equipe", "Score Median Equipe"]),
        visual(p, "bar_region", "clusteredBarChart", 20, 240, 760, 470,
               {"Category": [C(ETAB, "region"), C(ETAB, "gouvernorat"), C(ETAB, "nom_etablissement")],
                "Y": [M("Score Moyen Equipe")]},
               title="Score moyen par région (clic droit › Explorer : gouvernorat, établissement)",
               sort=(M("Score Moyen Equipe"), "Descending")),
        visual(p, "histo", "clusteredColumnChart", 800, 240, 520, 470,
               {"Category": [C("fact_participation_equipe", "tranche_score")], "Y": [M("Nb Equipes")]},
               title="Distribution des scores (équipes par tranche)",
               sort=(C("fact_participation_equipe", "tranche_score"), "Ascending")),
        visual(p, "etab_suivi", "tableEx", 1340, 240, 560, 470,
               {"Values": [C(ETAB, "nom_etablissement"), M("Nb Equipes"), M("Score Moyen Equipe"), M("Ecart Score vs National")]},
               title="Établissements à accompagner (écart au national)", sort=(M("Ecart Score vs National"), "Ascending")),
        visual(p, "top10", "tableEx", 20, 730, 930, 330,
               {"Values": [C("dim_equipe", "id_equipe"), M("Etablissement Top 10"), M("Score Top 10")]},
               title="Top 10 des équipes", sort=(M("Score Top 10"), "Descending")),
        visual(p, "flop10", "tableEx", 970, 730, 930, 330,
               {"Values": [C("dim_equipe", "id_equipe"), M("Etablissement Flop 10"), M("Score Flop 10")]},
               title="10 équipes les plus faibles (ex æquo inclus)", sort=(M("Score Flop 10"), "Ascending")),
    ]


def page_p2():
    p = "P2"
    return "P2 - Mon établissement", [
        *header(p, "Mon établissement face aux établissements similaires",
                "Directeur · similaires = même type d'établissement et même zone (rurale / urbaine), hors établissement choisi"),
        *slicers(p, ("s_etab", C(ETAB, "nom_etablissement"), "Choisir un établissement", True)),
        *cards(p, ["Score Moyen Equipe", "Score Moyen Etab Similaires", "Ecart Score vs National", "Taux Maitrise",
                   "Classe Priorite Etab", "Groupe Cluster Etab"]),
        visual(p, "bar_comp", "clusteredBarChart", 20, 240, 1100, 820,
               {"Category": [C("dim_competence", "competence")], "Y": [M("Taux Maitrise"), M("Taux Maitrise Etab Similaires")]},
               title="Taux de maîtrise par compétence : mon établissement vs similaires",
               sort=(M("Taux Maitrise"), "Ascending")),
        visual(p, "tab_comp", "tableEx", 1140, 240, 760, 820,
               {"Values": [C("dim_competence", "competence"), M("Taux Maitrise"), M("Ecart vs Similaires (pts)"),
                           M("Ecart Maitrise vs National (pts)"), M("Competence A Renforcer")]},
               title="Compétences à renforcer", sort=(M("Ecart vs Similaires (pts)"), "Ascending")),
    ]


def page_p3():
    p = "P3"
    return "P3 - Exercices", [
        *header(p, "Performances par exercice", "Expert pédagogique · taux de réussite = points obtenus / points possibles"),
        *slicers(p, ("s_region", C(ETAB, "region"), "Région"), ("s_type", C(ETAB, "type_etablissement"), "Type d'établissement")),
        visual(p, "bar_task", "clusteredBarChart", 20, 100, 760, 960,
               {"Category": [C("dim_task", "exercice")], "Y": [M("Taux Reussite")],
                "Tooltips": [M("% Echec"), M("% Reussite Totale")]},
               title="Taux de réussite par exercice (les plus difficiles en haut)", sort=(M("Taux Reussite"), "Ascending")),
        visual(p, "mat_region", "pivotTable", 800, 100, 1100, 520,
               {"Rows": [C("dim_task", "exercice")], "Columns": [C(ETAB, "region")], "Values": [M("Taux Reussite")]},
               title="Réussite par exercice et par région (rouge = difficile)", objects=heat("Taux Reussite")),
        visual(p, "tab_diff", "tableEx", 800, 640, 1100, 420,
               {"Values": [C(ETAB, "nom_etablissement"), C("dim_task", "exercice"), M("Taux Reussite"),
                           M("Ecart Reussite vs National (pts)")]},
               title="Établissements en difficulté sur un exercice (écart au national)",
               sort=(M("Ecart Reussite vs National (pts)"), "Ascending")),
    ]


def page_p4():
    p = "P4"
    prof = "gold_profil_etablissement"
    return "P4 - Compétences", [
        *header(p, "Compétences : pensée informatique et raisonnement scientifique",
                "Expert pédagogique · maîtrise = Σ points obtenus / Σ points possibles (40 × poids de la compétence)"),
        *slicers(p, ("s_region", C(ETAB, "region"), "Région"), ("s_type", C(ETAB, "type_etablissement"), "Type d'établissement")),
        visual(p, "bar_ct", "clusteredBarChart", 20, 100, 620, 470,
               {"Category": [C("dim_competence", "competence")], "Y": [M("Taux Maitrise")]},
               title="9 compétences CT (les moins maîtrisées en haut)", sort=(M("Taux Maitrise"), "Ascending")),
        visual(p, "bar_sr", "clusteredBarChart", 660, 100, 520, 470,
               {"Category": [C("dim_competence", "categorie_sr")], "Y": [M("Taux Maitrise")]},
               title="4 sous-compétences de raisonnement scientifique", sort=(M("Taux Maitrise"), "Ascending")),
        visual(p, "decomp", "decompositionTreeVisual", 1200, 100, 700, 470,
               {"Analyze": [M("Taux Maitrise")],
                "ExplainBy": [C("dim_competence", "categorie_sr"), C("dim_competence", "sous_competence_sr"),
                              C("dim_competence", "competence"), C(ETAB, "region")]},
               title="Arbre de décomposition (cliquer sur + pour descendre)"),
        visual(p, "mat_region", "pivotTable", 20, 590, 920, 470,
               {"Rows": [C(ETAB, "region")], "Columns": [C("dim_competence", "competence")], "Values": [M("Taux Maitrise")]},
               title="Profils de compétences par région (rouge = moins maîtrisé)", objects=heat("Taux Maitrise")),
        visual(p, "scatter_ctsr", "scatterChart", 960, 590, 460, 470,
               {"Category": [C(prof, "nom_etablissement")], "X": [S(prof, "indice_ct")], "Y": [S(prof, "indice_sr")],
                "Series": [C(prof, "region")]},
               title="Extension 1 : indice CT vs indice SR"),
        visual(p, "tab_deseq", "tableEx", 1440, 590, 460, 470,
               {"Values": [C(prof, "nom_etablissement"), C(prof, "competence_la_plus_faible"), M("Coef Variation CT")]},
               title="Profils déséquilibrés", sort=(M("Coef Variation CT"), "Descending"),
               filters=[keep(prof, "profil_desequilibre", ["true"])]),
    ]


def page_p5():
    p = "P5"
    return "P5 - Environnement numérique", [
        *header(p, "Environnement numérique des établissements",
                "Responsable transformation numérique · bonne connectivité = connecté, sinon couverture 4G"),
        *slicers(p, ("s_annee", C("dim_annee", "annee"), "Année de relevé"), ("s_region", C(ETAB, "region"), "Région")),
        *cards(p, ["Nb Etab Connectes", "Nb Etab Non Connectes", "Nb Etab Connexion Inconnue", "% Bonne Connectivite",
                   "% Couverture 4G", "Ecart Score Bonne vs Mauvaise"]),
        visual(p, "couv_region", "hundredPercentStackedBarChart", 20, 240, 620, 480,
               {"Category": [C(ETAB, "region")], "Series": [C("fact_connectivite", "meilleure_couverture")],
                "Y": [M("Nb Etab Releves")]},
               title="Meilleure couverture Internet par région",
               objects=colors("fact_connectivite", "meilleure_couverture",
                              {"4G": TEAL, "3G": AMBER, "2G": RED, "Zone blanche": "#12303B", "Inconnue": GREY})),
        visual(p, "score_conn", "clusteredColumnChart", 660, 240, 560, 480,
               {"Category": [C(ETAB, "type_etablissement")], "Series": [C(ETAB, "etat_connectivite")],
                "Y": [M("Score Moyen Equipe")]},
               title="Score moyen par type d'établissement et connectivité",
               objects=colors(ETAB, "etat_connectivite", {"Bonne": TEAL, "Mauvaise": RED, "Non renseigné": GREY})),
        visual(p, "quadrant", "scatterChart", 1240, 240, 660, 480,
               {"Category": [C("gold_profil_region", "gouvernorat")], "X": [S("gold_profil_region", "pct_bonne_connectivite")],
                "Y": [S("gold_profil_region", "score_moyen_equipe")], "Series": [C("gold_profil_region", "quadrant")]},
               title="Gouvernorats : performance × infrastructure (bas gauche = double faiblesse)"),
        visual(p, "tab_faible", "tableEx", 20, 740, 1880, 320,
               {"Values": [C(ETAB, "nom_etablissement"), C(ETAB, "gouvernorat"), C(ETAB, "type_etablissement"),
                           C(ETAB, "connexion"), C(ETAB, "meilleure_couverture"), C(ETAB, "zone"), M("Score Moyen Equipe")]},
               title="Établissements à faible connectivité (dernier relevé)",
               filters=[keep(ETAB, "etat_connectivite", ["Mauvaise"])]),
    ]


def page_p6():
    p = "P6"
    return "P6 - Evolution", [
        *header(p, "Évolution dans le temps", "Responsable national · relevés de connectivité 2016 et 2017"),
        *cards(p, ["% Bonne Connectivite 2016", "% Bonne Connectivite 2017", "% Couverture 4G 2016", "% Couverture 4G 2017",
                   "Nb Etab Suivis 2 Annees"]),
        visual(p, "col_region", "clusteredColumnChart", 20, 240, 1140, 520,
               {"Category": [C(ETAB, "region")], "Y": [M("% Bonne Connectivite 2016"), M("% Bonne Connectivite 2017")]},
               title="Part d'établissements bien connectés par région, 2016 vs 2017"),
        visual(p, "tab_tendance", "tableEx", 1180, 240, 720, 520,
               {"Values": [C(ETAB, "region"), M("% Bonne Connectivite 2016"), M("% Bonne Connectivite 2017"),
                           M("Evolution Bonne Connectivite (pts)"), M("Tendance Region")]},
               title="Régions qui progressent ou reculent", sort=(M("Evolution Bonne Connectivite (pts)"), "Descending")),
        textbox(p, "limites", [
            "Limites des données",
            "• Une seule campagne de scores (2018) : l'évolution du score moyen, du nombre de candidats et des compétences "
            "entre campagnes n'est pas mesurable avec les données fournies.",
            "• Les relevés 2016 (66) et 2017 (120) portent surtout sur des établissements différents : la baisse apparente "
            "vient en grande partie du changement d'échantillon.",
            "• Seuls 9 établissements sont suivis les deux années : les tendances par région sont indicatives."],
            20, 780, 1880, 280, size=13),
    ]


def page_p7():
    p = "P7"
    prio, clu = "gold_priorite_etablissement", "gold_cluster_etablissement"
    return "P7 - Priorites", [
        *header(p, "Priorités d'intervention et segmentation",
                "Extensions 2 et 3 · indice = 50 % performance + 30 % compétence la plus faible + 20 % connectivité"),
        *slicers(p, ("s_classe", C(prio, "classe_priorite"), "Classe de priorité"),
                 ("s_cluster", C(clu, "libelle_cluster"), "Groupe (clustering)"), ("s_region", C(ETAB, "region"), "Région")),
        visual(p, "tab_prio", "tableEx", 20, 100, 1100, 960,
               {"Values": [C(prio, "rang_priorite"), C(prio, "nom_etablissement"), C(prio, "gouvernorat"),
                           C(prio, "classe_priorite"), C(prio, "indice_priorite"), C(prio, "competence_la_plus_faible"),
                           C(prio, "etat_connectivite")]},
               title="Établissements classés par priorité (les non classés sont en bas)",
               sort=(C(prio, "indice_priorite"), "Descending")),
        visual(p, "col_classe", "clusteredColumnChart", 1140, 100, 760, 400,
               {"Category": [C(prio, "classe_priorite")], "Y": [M("Nb Etab Classes")]},
               title="Établissements par classe de priorité", sort=(C(prio, "classe_priorite"), "Ascending")),
        visual(p, "scatter_cluster", "scatterChart", 1140, 520, 760, 540,
               {"Category": [C(ETAB, "nom_etablissement")], "X": [M("Taux Reussite")], "Y": [M("Coef Variation CT")],
                "Series": [C(clu, "libelle_cluster")]},
               title="Segmentation K-Means : réussite × déséquilibre des compétences"),
    ]


def page_p8():
    p = "P8"
    q = "gold_qualite_controles"
    return "P8 - Qualite des donnees", [
        *header(p, "Qualité des données", "53 règles automatisées, rejouées à chaque exécution des notebooks Databricks"),
        *cards(p, ["Nb Regles Qualite", "% Regles OK", "Nb Regles KO"]),
        visual(p, "col_nb", "clusteredColumnChart", 20, 240, 560, 820,
               {"Category": [C(q, "notebook")], "Y": [M("Nb Regles Qualite")]}, title="Règles par notebook"),
        visual(p, "tab_regles", "tableEx", 600, 240, 1300, 820,
               {"Values": [C(q, "notebook"), C(q, "regle"), C(q, "table_cible"), C(q, "statut"), C(q, "valeur"), C(q, "detail")]},
               title="Détail des contrôles", sort=(C(q, "notebook"), "Ascending")),
    ]


PAGE_BUILDERS = [page_p1, page_p2, page_p3, page_p4, page_p5, page_p6, page_p7, page_p8]


def main():
    for d in PAGES.iterdir():
        if d.is_dir():
            shutil.rmtree(d)
    order = []
    for build in PAGE_BUILDERS:
        display, visuals = build()
        pid = uid("page", display)
        pdir = PAGES / pid
        (pdir / "visuals").mkdir(parents=True)
        (pdir / "page.json").write_text(json.dumps({"$schema": PAGE_SCHEMA, "name": pid, "displayName": display,
                                                    "displayOption": "FitToPage", "height": 1080, "width": 1920},
                                                   indent=2, ensure_ascii=False), encoding="utf-8")
        for name, v in visuals:
            (pdir / "visuals" / name).mkdir()
            (pdir / "visuals" / name / "visual.json").write_text(json.dumps(v, indent=2, ensure_ascii=False), encoding="utf-8")
        order.append(pid)
        print(f"{display}: {len(visuals)} visuels")
    (PAGES / "pages.json").write_text(json.dumps({"$schema": PAGES_SCHEMA, "pageOrder": order, "activePageName": order[0]},
                                                 indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
