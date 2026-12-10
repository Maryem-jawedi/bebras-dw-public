"""Génère la table de mesures Power BI (_Mesures.tmdl) à partir de powerbi/mesures.dax.

Usage :  python tools/dax_to_tmdl.py   (Power BI Desktop FERMÉ, sinon il écrase le fichier à la sauvegarde)
* « // ---------- Dossier : X ---------- »  -> displayFolder de toutes les mesures qui suivent
* commentaires « // ... » juste au-dessus d'une mesure -> description (info-bulle dans Power BI)
* format d'affichage déduit du nom de la mesure (voir fmt()).
"""
import re
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "powerbi" / "mesures.dax"
MODEL = ROOT / "powerbi" / "work.SemanticModel" / "definition"
OUT = MODEL / "tables" / "_Mesures.tmdl"
NS = uuid.UUID("6f1c2a10-0000-4000-8000-bebea5000000")   # lineageTag stable d'une génération à l'autre


def fmt(name):
    if name in ("Competence A Renforcer", "Tendance Region", "Etablissement Equipe", "Etablissement Top 10", "Etablissement Flop 10",
                "Classe Priorite Etab", "Groupe Cluster Etab"):
        return None                                   # mesures texte
    if "(pts)" in name:
        return "+0.0;-0.0;0.0"
    if name.startswith(("Taux", "%", "Indice Difficulte")):
        return "0.0%"
    if name.startswith(("Indice Priorite", "Coef Variation")):
        return "0.000"
    if name.startswith(("Nb", "Rang", "Etab En")):
        return "#,0"
    return "0.0"                                      # scores et écarts de score


def parse(text):
    folder, comments, measures, cur = "", [], [], None
    for line in text.splitlines():
        m_folder = re.match(r"//\s*-+\s*Dossier\s*:\s*(.+?)\s*-+\s*$", line)
        if m_folder:
            folder, comments, cur = m_folder.group(1), [], None
            continue
        m_new = re.match(r"^([^\s/].*?)\s+=\s*$", line)   # en-tête : « Nom = » seul sur sa ligne
        if m_new:
            cur = {"name": m_new.group(1).strip(), "folder": folder, "desc": " ".join(comments), "body": []}
            measures.append(cur)
            comments = []
        elif line.startswith("//"):
            cur = None
            txt = line.lstrip("/ ").strip()
            if txt and not txt.startswith("="):
                comments.append(txt)
        elif line.strip() == "":
            cur = None if (cur and cur["body"]) else cur
        elif cur is not None:
            cur["body"].append(line)
    return measures


def tmdl_name(n):
    return n if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", n) else "'" + n.replace("'", "''") + "'"


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    measures = parse(SRC.read_text(encoding="utf-8"))
    out = ["table _Mesures", f"\tlineageTag: {uuid.uuid5(NS, '_Mesures')}", ""]
    for m in measures:
        if m["desc"]:
            out.append(f"\t/// {m['desc']}")
        body = [l.rstrip() for l in m["body"] if l.strip()]
        out.append(f"\tmeasure {tmdl_name(m['name'])} =")
        out += ["\t\t\t" + l.replace("    ", "\t") for l in body]
        f = fmt(m["name"])
        if f:
            out.append(f"\t\tformatString: {f}")
        out.append(f"\t\tdisplayFolder: {m['folder']}")
        out.append(f"\t\tlineageTag: {uuid.uuid5(NS, m['name'])}")
        out.append("")
    out += ["\tcolumn Colonne", "\t\tdataType: string", "\t\tisHidden",
            f"\t\tlineageTag: {uuid.uuid5(NS, '_Mesures.Colonne')}", "\t\tsummarizeBy: none",
            "\t\tsourceColumn: Colonne", "",
            "\tpartition _Mesures = m", "\t\tmode: import", "\t\tsource =",
            "\t\t\t\tlet", "\t\t\t\t    Source = #table(type table [Colonne = text], {})",
            "\t\t\t\tin", "\t\t\t\t    Source", ""]
    OUT.write_text("\n".join(out), encoding="utf-8")

    model = MODEL / "model.tmdl"
    txt = model.read_text(encoding="utf-8")
    if "ref table _Mesures" not in txt:
        txt = txt.replace("ref table dim_annee", "ref table _Mesures\nref table dim_annee", 1)
        model.write_text(txt, encoding="utf-8")
    print(f"{len(measures)} mesures écrites dans {OUT.relative_to(ROOT)}")
    for m in measures:
        print(f"  [{m['folder']}] {m['name']}")


if __name__ == "__main__":
    main()
