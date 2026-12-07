"""make_tables.py : transforme les CSV de resultats en tableaux Markdown pour le README.

Usage :
  python3 make_tables.py resultats/2018_6w_100pct_v2 [logs/6w_100pct_v2.txt] > tables.md
"""
import csv
import glob
import os
import re
import sys


def lire(dossier, sous):
    direct = os.path.join(dossier, sous + ".csv")
    if os.path.exists(direct):
        fichiers = [direct]
    else:
        fichiers = sorted(glob.glob(os.path.join(dossier, sous, "part-*.csv")))
    if not fichiers:
        sys.exit(f"Aucun CSV pour {dossier}/{sous}")
    with open(fichiers[0], newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def sci(x, n=2):
    return f"{float(x):.{n}e}"


def titre(t):
    return (t or "?").replace("|", "\\|")


dossier = sys.argv[1]

print("### Top 20 du PageRank\n")
print("| # | Page | PageRank |")
print("|---|---|---|")
for i, r in enumerate(lire(dossier, "top_pr"), 1):
    print(f"| {i} | {titre(r['titre'])} | {sci(r['pr'], 3)} |")

print("\n### Top 20 du PPR depuis la page source\n")
print("| # | Page | PPR |")
print("|---|---|---|")
for i, r in enumerate(lire(dossier, "top_ppr"), 1):
    print(f"| {i} | {titre(r['titre'])} | {sci(r['ppr'], 3)} |")

print("\n### Top 20 du rapport PPR / PR\n")
print("| # | Page | PPR | PR | PPR / PR |")
print("|---|---|---|---|---|")
for i, r in enumerate(lire(dossier, "top_rapport"), 1):
    print(f"| {i} | {titre(r['titre'])} | {sci(r['ppr'])} | {sci(r['pr'])} | {float(r['rapport']):.0f} |")

if len(sys.argv) > 2:
    print("\n### Etude du seuil\n")
    print("| Seuil sur le PPR | Pages retenues | Pages communes avec le top 20 de reference |")
    print("|---|---|---|")
    motif = re.compile(r"\[seuil\] s=(\S+) pages_retenues=(\d+) top20_communs_avec_seuil_\S+=(\d+/20)")
    with open(sys.argv[2], encoding="utf-8", errors="ignore") as f:
        for ligne in f:
            m = motif.search(ligne)
            if m:
                print(f"| {m.group(1)} | {int(m.group(2)):,} | {m.group(3)} |".replace(",", " "))
