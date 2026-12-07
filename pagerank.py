"""PageRank et PageRank personnalisé (PPR) en PySpark DataFrame, sur le graphe des liens de Wikipedia.

Usage :
  gcloud dataproc jobs submit pyspark pagerank.py --cluster=... --region=... -- \
      --liens gs://BUCKET/parquet/2018/liens --titres gs://BUCKET/parquet/2018/titres \
      --sortie gs://BUCKET/resultats/2018_2w --P 48 --fraction 0.1
"""
import argparse
import time
from pyspark.sql import SparkSession, functions as F

NANTES = 67453


def preparer(liens, P):
    """Calcule UNE FOIS les tables partitionnées et les met en cache.
    liens_deg est découpé par src, pages par page, avec le même P (co-partitionnement)."""
    t0 = time.time()
    pages = (liens.select(F.col("src").alias("page"))
             .union(liens.select(F.col("dst").alias("page")))
             .distinct().repartition(P, "page").cache())
    deg = liens.groupBy("src").agg(F.count("*").alias("deg"))
    liens_deg = liens.join(deg, "src").repartition(P, "src").cache()
    # pages sans lien sortant (terme D), calculées une seule fois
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
        if i == 1:                       # i=1 : rangs vient d'un localCheckpoint
            print(f"[plan {nom}] plan d'une iteration :")
            recu.explain()
        D = (rangs.join(sans_sortant, "page", "left_semi")
             .agg(F.sum("rang")).first()[0]) or 0.0
        rangs = (pages.join(recu, pages.page == recu.dst, "left")
                 .select("page",
                         ((1 - d) * F.col("v")
                          + d * (F.coalesce(F.col("recu"), F.lit(0.0)) + F.col("v") * F.lit(D))
                          ).alias("rang")))
        rangs = rangs.localCheckpoint()  # coupe la lignée (matérialise le résultat)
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
    ap.add_argument("--source", type=int, default=NANTES)
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("pagerank")
             .config("spark.sql.shuffle.partitions", str(a.P))      # le groupBy sort P partitions
             .config("spark.sql.adaptive.enabled", "false")         # AQE coupé : plan stable
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")  # pas de broadcast join
             .getOrCreate())
    print(f"[conf] cores={spark.sparkContext.defaultParallelism} P={a.P} fraction={a.fraction}")

    liens = spark.read.parquet(a.liens)
    if a.fraction < 1.0:
        liens = liens.sample(a.fraction, seed=42)
    titres = spark.read.parquet(a.titres)

    pages, liens_deg, sans, N, t_prep = preparer(liens, a.P)
    nb_exec = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
    print(f"[conf] apres preparation : cores={spark.sparkContext.defaultParallelism} executeurs={nb_exec}")

    # --- PageRank classique : v = 1/N
    pages_pr = pages.withColumn("v", F.lit(1.0 / N))
    pr, t_it_pr = pagerank(pages_pr, liens_deg, sans, n_iter=a.n_iter, nom="PR")

    # --- PPR : v = 1 sur la page source (Nantes)
    pages_ppr = pages.withColumn("v", F.when(F.col("page") == a.source, 1.0).otherwise(0.0))
    ppr, t_it_ppr = pagerank(pages_ppr, liens_deg, sans, n_iter=a.n_iter, nom="PPR")

    # --- Rapport PPR / PR (on écarte la page source et les pages dont le PPR est sous le seuil)
    rapport = (ppr.select("page", F.col("rang").alias("ppr"))
               .join(pr.select("page", F.col("rang").alias("pr")), "page")
               .filter((F.col("ppr") > a.seuil) & (F.col("page") != a.source))
               .withColumn("rapport", F.col("ppr") / F.col("pr")))

    tops = {
        "top_pr": pr.select("page", F.col("rang").alias("pr")).orderBy(F.desc("pr")).limit(20),
        "top_ppr": ppr.select("page", F.col("rang").alias("ppr")).orderBy(F.desc("ppr")).limit(20),
        "top_rapport": rapport.orderBy(F.desc("rapport")).limit(20),
    }
    for nom, df in tops.items():
        res = df.join(titres, "page", "left")
        col = {"top_pr": "pr", "top_ppr": "ppr", "top_rapport": "rapport"}[nom]
        res = res.orderBy(F.desc(col))
        print(f"[{nom}]")
        res.show(20, truncate=False)
        res.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{a.sortie}/{nom}")

    print(f"[RESUME] P={a.P} fraction={a.fraction} prep={t_prep:.1f}s "
          f"iter_PR={t_it_pr:.2f}s iter_PPR={t_it_ppr:.2f}s")


if __name__ == "__main__":
    main()
