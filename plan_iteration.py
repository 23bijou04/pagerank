"""plan_iteration.py : affiche les plans d'execution COMPLETS d'une iteration du PageRank.

Meme preparation et meme boucle que pagerank.py, mais seulement quelques iterations,
et a l'iteration 1 (rangs issus d'un localCheckpoint) on affiche trois plans :
  [plan A] calcul des contributions recues par page (jointure liens/rangs + groupBy dst)
  [plan B] construction des NOUVEAUX rangs (jointure pages/recu + formule), AVANT le checkpoint
  [plan C] calcul du terme D (rang total des pages sans lien sortant)

Usage :
  gcloud dataproc jobs submit pyspark gs://BUCKET/code/plan_iteration.py --cluster=... --region=... -- \
      --liens gs://BUCKET/parquet/2018/liens --P 48 --n_iter 3
"""
import argparse
from pyspark.sql import SparkSession, functions as F


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--liens", required=True)
    ap.add_argument("--P", type=int, default=48)
    ap.add_argument("--n_iter", type=int, default=3)
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("plan_iteration")
             .config("spark.sql.shuffle.partitions", str(a.P))
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")
             .getOrCreate())

    liens = spark.read.parquet(a.liens)
    P = a.P

    # --- meme preparation que pagerank.py
    pages = (liens.select(F.col("src").alias("page"))
             .union(liens.select(F.col("dst").alias("page")))
             .distinct().repartition(P, "page").cache())
    deg = liens.groupBy("src").agg(F.count("*").alias("deg"))
    liens_deg = liens.join(deg, "src").repartition(P, "src").cache()
    sans = (pages.join(deg, pages.page == deg.src, "left_anti")
            .select("page").repartition(P, "page").cache())
    N = pages.count()
    print(f"[prep] pages={N} liens={liens_deg.count()} sans_sortant={sans.count()}")
    print(f"[conf] apres preparation : cores={spark.sparkContext.defaultParallelism}")

    d = 0.85
    pages_pr = pages.withColumn("v", F.lit(1.0 / N))
    rangs = pages_pr.select("page", F.col("v").alias("rang"))

    for i in range(a.n_iter):
        recu = (liens_deg.join(rangs, liens_deg.src == rangs.page)
                .groupBy("dst")
                .agg(F.sum(F.col("rang") / F.col("deg")).alias("recu")))
        D_df = rangs.join(sans, "page", "left_semi").agg(F.sum("rang").alias("D"))
        D = D_df.first()[0] or 0.0
        nouveau = (pages_pr.join(recu, pages_pr.page == recu.dst, "left")
                   .select("page",
                           ((1 - d) * F.col("v")
                            + d * (F.coalesce(F.col("recu"), F.lit(0.0)) + F.col("v") * F.lit(D))
                            ).alias("rang")))
        if i == 1:
            print("[plan A] contributions (jointure liens/rangs + groupBy dst) :")
            recu.explain()
            print("[plan B] nouveaux rangs (jointure pages/recu + formule), avant checkpoint :")
            nouveau.explain()
            print("[plan C] terme D (pages sans lien sortant) :")
            D_df.explain()
            print("[fin des plans]")
        rangs = nouveau.localCheckpoint()
        print(f"[iter] {i} terminee")


if __name__ == "__main__":
    main()
