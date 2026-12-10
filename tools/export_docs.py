"""Exporte les livrables Markdown en PDF (diagrammes Mermaid rendus) via Microsoft Edge en mode headless.

Usage : python tools/export_docs.py            -> docs/pdf/*.pdf
"""
import pathlib
import re
import subprocess
import sys

import markdown

ROOT = pathlib.Path(__file__).resolve().parent.parent
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
DOCS = {
    "livrable1_cahier_des_charges.md": "Livrable1_Cahier_des_charges.pdf",
    "livrable2_conception_dw.md": "Livrable2_Conception_DW.pdf",
    "dictionnaire_donnees.md": "Livrable2_Annexe_Dictionnaire_donnees.pdf",
    "preparation_soutenance.md": "Preparation_soutenance.pdf",
}

CSS = """
@page { size: A4; margin: 16mm 14mm; }
body { font-family: 'Segoe UI', Arial, sans-serif; font-size: 10.5pt; color: #1D2B30; line-height: 1.45; }
h1 { color: #12303B; border-bottom: 3px solid #1F7A8C; padding-bottom: 6px; font-size: 20pt; }
h2 { color: #1F7A8C; margin-top: 22px; font-size: 14.5pt; page-break-after: avoid; }
h3 { color: #12303B; font-size: 12pt; page-break-after: avoid; }
table { border-collapse: collapse; width: 100%; margin: 8px 0 14px; font-size: 9pt; page-break-inside: auto; }
tr { page-break-inside: avoid; }
th { background: #12303B; color: white; text-align: left; padding: 5px 6px; }
td { border-bottom: 1px solid #D5E0E3; padding: 4px 6px; vertical-align: top; }
tr:nth-child(even) td { background: #F3F6F7; }
code { background: #EEF3F4; padding: 1px 4px; border-radius: 3px; font-size: 9pt; }
pre { background: #F3F6F7; padding: 8px; border-radius: 4px; font-size: 8.5pt; white-space: pre-wrap; }
blockquote { border-left: 4px solid #E8A33D; margin: 10px 0; padding: 4px 12px; background: #FBF5EA; }
.mermaid { text-align: center; margin: 12px 0; page-break-inside: avoid; }
details { margin: 6px 0; } summary { font-weight: 600; }
"""


def to_html(md_text, title):
    # Les blocs ```mermaid deviennent des <div class="mermaid"> rendus par mermaid.js
    blocks = []

    def keep(m):
        blocks.append(m.group(1))
        return f"\n\nMERMAIDBLOCK{len(blocks) - 1}\n\n"

    md_text = re.sub(r"```mermaid\n(.*?)```", keep, md_text, flags=re.S)
    body = markdown.markdown(md_text, extensions=["tables", "fenced_code", "sane_lists"])
    for i, b in enumerate(blocks):
        body = body.replace(f"<p>MERMAIDBLOCK{i}</p>", f'<div class="mermaid">{b}</div>')
    return f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><title>{title}</title>
<style>{CSS}</style>
<script src="https://cdn.jsdelivr.net/npm/mermaid@10/dist/mermaid.min.js"></script>
<script>mermaid.initialize({{startOnLoad: true, theme: 'neutral', securityLevel: 'loose'}});</script>
</head><body>{body}</body></html>"""


def main():
    out = ROOT / "docs" / "pdf"
    out.mkdir(exist_ok=True)
    for src, pdf in DOCS.items():
        path = ROOT / "docs" / src
        if not path.exists():
            continue
        html = out / (path.stem + ".html")
        html.write_text(to_html(path.read_text(encoding="utf-8"), path.stem), encoding="utf-8")
        target = out / pdf
        subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
                        "--virtual-time-budget=15000", f"--print-to-pdf={target}", html.as_uri()],
                       check=True, capture_output=True)
        html.unlink()
        print(f"{src} -> docs/pdf/{pdf} ({target.stat().st_size // 1024} Ko)")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
