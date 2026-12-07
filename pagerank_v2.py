"""pagerank_v2.py : meme algorithme que pagerank.py (boucle d'iterations et partitionnement inchanges).

Ajouts, uniquement APRES le calcul des rangs :
  - sauvegarde des rangs complets (PR et PPR) en Parquet ;
  - nombre exact de liens sortants / entrants de la page source (Nantes) ;
  - etude de sensibilite du seuil du rapport PPR/PR (plusieurs seuils, top 20 de chacun) ;
  - classements deterministes (departage des ex aequo par l'identifiant de la page).

Usage :
  gcloud dataproc jobs submit pyspark gs://BUCKET/code/pagerank_v2.py --cluster=... --region=... -- \
      --liens gs://BUCKET/parquet/2018/liens --titres gs://BUCKET/parquet/2018/titres \
      --sortie gs://BUCKET/resultats/2018_6w_100pct_v2 --P 48 --fraction 1.0
"""
import argparse
import time
from pyspark.sql import SparkSession, functions as F

NANTES = 67453


def preparer(liens, P):
    """Calcule UNE FOIS les tables partitionnees et les met en cache.
    liens_deg est decoupe par src, pages par page, avec le meme P (co-partitionnement)."""
    t0 = time.time()
    pages = (liens.select(F.col("src").alias("page"))
             .union(liens.select(F.col("dst").alias("page")))
             .distinct().repartition(P, "page").cache())
    deg = liens.groupBy("src").agg(F.count("*").alias("deg"))
    liens_deg = liens.join(deg, "src").repartition(P, "src").cache()
    sans_sortant = (pages.join(deg, pages.page == deg.src, "left_anti")
                    .select("page").repartition(P, "page").cache())
    N = pages.count()
    m = liens_deg.count()
    ns = sans_sortant.count()
    duree = time.time() - t0
    print(f"[prep] pages={N} liens={m} pages_sans_lien_sortant={ns} duree={duree:.1f}s")
    return pages, liens_deg, sans_sortant, N, duree


def pagerank(pages, liens_deg, sans_sortant, d=0.85, n_iter=20, nom=""):
    """pages doit contenir les colonnes (page, v). Une itération = 1 seul Exchange (le groupBy)."""
    rangs = pages.select("page", F.col("v").alias("rang"))
    durees = []
    for i in range(n_iter):
        t = time.time()
        recu = (liens_deg.join(rangs, liens_deg.src == rangs.page)
                .groupBy("dst")
                .agg(F.sum(F.col("rang") / F.col("deg")).alias("recu")))
        if i == 1:
            print(f"[plan {nom}] plan d'une iteration :")
            recu.explain()
        D = (rangs.join(sans_sortant, "page", "left_semi")
             .agg(F.sum("rang")).first()[0]) or 0.0
        rangs = (pages.join(recu, pages.page == recu.dst, "left")
                 .select("page",
                         ((1 - d) * F.col("v")
                          + d * (F.coalesce(F.col("recu"), F.lit(0.0)) + F.col("v") * F.lit(D))
                          ).alias("rang")))
        rangs = rangs.localCheckpoint()
        durees.append(time.time() - t)
    moy = sum(durees) / len(durees)
    somme = rangs.agg(F.sum("rang")).first()[0]
    print(f"[iter {nom}] {n_iter} iterations en {sum(durees):.1f}s, moyenne {moy:.2f}s/iteration, somme des rangs={somme:.12f}")
    return rangs, moy


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--liens", required=True)
    ap.add_argument("--titres", required=True)
    ap.add_argument("--sortie", required=True)
    ap.add_argument("--P", type=int, default=48)
    ap.add_argument("--n_iter", type=int, default=20)
    ap.add_argument("--fraction", type=float, default=1.0)
    ap.add_argument("--seuil", type=float, default=1e-7)
    ap.add_argument("--seuils", default="1e-9,1e-8,1e-7,1e-6,1e-5")
    ap.add_argument("--source", type=int, default=NANTES)
    ap.add_argument("--source_titre", default=None,
                    help="si fourni (ex: Nantes), l'identifiant de la page est cherche dans les titres")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("pagerank_v2")
             .config("spark.sql.shuffle.partitions", str(a.P))
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")
             .getOrCreate())
    print(f"[conf] cores={spark.sparkContext.defaultParallelism} P={a.P} fraction={a.fraction}")

    liens = spark.read.parquet(a.liens)
    if a.fraction < 1.0:
        liens = liens.sample(a.fraction, seed=42)
    titres = spark.read.parquet(a.titres)

    if a.source_titre:
        cand = titres.filter(F.col("titre") == a.source_titre).select("page").distinct().collect()
        if len(cand) != 1:
            raise SystemExit(f"[erreur] titre '{a.source_titre}' : {len(cand)} identifiant(s) trouve(s) dans {a.titres}")
        a.source = cand[0][0]
        print(f"[source] titre={a.source_titre} id={a.source}")

    pages, liens_deg, sans, N, t_prep = preparer(liens, a.P)
    nb_exec = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
    print(f"[conf] apres preparation : cores={spark.sparkContext.defaultParallelism} executeurs={nb_exec}")

    # --- PageRank classique : v = 1/N
    pages_pr = pages.withColumn("v", F.lit(1.0 / N))
    pr, t_it_pr = pagerank(pages_pr, liens_deg, sans, n_iter=a.n_iter, nom="PR")

    # --- PPR : v = 1 sur la page source
    pages_ppr = pages.withColumn("v", F.when(F.col("page") == a.source, 1.0).otherwise(0.0))
    ppr, t_it_ppr = pagerank(pages_ppr, liens_deg, sans, n_iter=a.n_iter, nom="PPR")

    # ------------------------------------------------------------------
    # Post-traitement (hors mesures de temps ci-dessus)
    # ------------------------------------------------------------------
    print(f"[pages] N={N} 1/N={1.0 / N:.3e}")
    deg_src = liens_deg.filter(F.col("src") == a.source).select("deg").first()
    entrants = liens_deg.filter(F.col("dst") == a.source).count()
    print(f"[source] page={a.source} liens_sortants={deg_src[0] if deg_src else 0} liens_entrants={entrants}")
    n_pos = ppr.filter(F.col("rang") > 0).count()
    print(f"[ppr] pages_avec_ppr_strictement_positif={n_pos} sur {N}")

    # rangs complets sauvegardes (reutilisables sans refaire le calcul)
    pr.write.mode("overwrite").parquet(f"{a.sortie}/rangs_pr")
    ppr.write.mode("overwrite").parquet(f"{a.sortie}/rangs_ppr")

    rapport_all = (ppr.select("page", F.col("rang").alias("ppr")).filter(F.col("ppr") > 0)
                   .join(pr.select("page", F.col("rang").alias("pr")), "page")
                   .filter(F.col("page") != a.source)
                   .withColumn("rapport", F.col("ppr") / F.col("pr"))
                   .cache())
    print(f"[rapport] pages_candidates(ppr>0, hors source)={rapport_all.count()}")

    # --- Etude de sensibilite du seuil
    seuils = sorted(set([float(x) for x in a.seuils.split(",")] + [a.seuil]))
    res = {}
    for s in seuils:
        filtre = rapport_all.filter(F.col("ppr") > s)
        n = filtre.count()
        top = (filtre.orderBy(F.desc("rapport"), "page").limit(20)
               .join(titres, "page", "left")
               .orderBy(F.desc("rapport"), "page").cache())
        rows = top.collect()
        res[s] = (n, [r["page"] for r in rows], rows[-1]["rapport"] if rows else None)
        top.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{a.sortie}/seuils/seuil_{s:g}")
    ref = set(res[a.seuil][1])
    for s in seuils:
        n, pages_top, rmin = res[s]
        commun = len(ref & set(pages_top))
        print(f"[seuil] s={s:g} pages_retenues={n} top20_communs_avec_seuil_{a.seuil:g}={commun}/20 rapport_20e={rmin}")

    # --- Classements finaux (departage deterministe par identifiant de page)
    tops = {
        "top_pr": (pr.select("page", F.col("rang").alias("pr")), "pr"),
        "top_ppr": (ppr.select("page", F.col("rang").alias("ppr")), "ppr"),
        "top_rapport": (rapport_all.filter(F.col("ppr") > a.seuil), "rapport"),
    }
    for nom, (df, col) in tops.items():
        out = (df.orderBy(F.desc(col), "page").limit(20)
               .join(titres, "page", "left").orderBy(F.desc(col), "page"))
        print(f"[{nom}]")
        out.show(20, truncate=False)
        out.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{a.sortie}/{nom}")

    print(f"[RESUME] P={a.P} fraction={a.fraction} prep={t_prep:.1f}s "
          f"iter_PR={t_it_pr:.2f}s iter_PPR={t_it_ppr:.2f}s")


if __name__ == "__main__":
    main()
