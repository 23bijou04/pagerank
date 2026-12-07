"""Conversion du .csv.gz de WikiLinkGraphs en Parquet (à faire UNE SEULE FOIS par fichier).

Le .gz n'est pas découpable : l'étape 1 est lue par un seul cœur, c'est normal et inévitable.
Ensuite tout part de fichiers Parquet découpables, lus par tous les cœurs.

Usage :
  gcloud dataproc jobs submit pyspark convert_parquet.py --cluster=... --region=... -- \
      gs://BUCKET/data/wiki2018.csv.gz gs://BUCKET/parquet/2018
"""
import sys
import time
from pyspark.sql import SparkSession, functions as F

entree, sortie = sys.argv[1], sys.argv[2]
NB_FICHIERS = 48

spark = SparkSession.builder.appName("convert_parquet").getOrCreate()

# Étape 1 : lecture du .gz (un seul cœur) -> Parquet brut, en 48 morceaux découpables
t0 = time.time()
brut = (spark.read.option("header", True).option("sep", "\t").csv(entree))
brut.repartition(NB_FICHIERS).write.mode("overwrite").parquet(sortie + "/brut")
print(f"[convert] étape 1 (lecture .gz -> parquet brut) : {time.time() - t0:.1f}s")

# Étape 2 : à partir du Parquet (tous les cœurs), on fabrique les tables propres
t1 = time.time()
brut = spark.read.parquet(sortie + "/brut")

liens = (brut.select(F.col("page_id_from").cast("int").alias("src"),
                     F.col("page_id_to").cast("int").alias("dst"))
         .dropna().distinct())
liens.repartition(NB_FICHIERS).write.mode("overwrite").parquet(sortie + "/liens")

titres = (brut.select(F.col("page_id_from").cast("int").alias("page"), F.col("page_title_from").alias("titre"))
          .union(brut.select(F.col("page_id_to").cast("int").alias("page"), F.col("page_title_to").alias("titre")))
          .dropna().distinct())
titres.repartition(8).write.mode("overwrite").parquet(sortie + "/titres")
print(f"[convert] étape 2 (liens + titres) : {time.time() - t1:.1f}s")

l = spark.read.parquet(sortie + "/liens")
print("[convert] nombre de liens :", l.count())
