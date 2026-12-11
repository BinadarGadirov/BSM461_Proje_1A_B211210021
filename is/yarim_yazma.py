# -*- coding: utf-8 -*-
"""Atomik yazma deneyi (Z7, Z4, Z11) için büyük bir üzerine yazma işi.

  --hedef delta    → s3://tablolar/satis/atomik_delta     (Delta: commit _delta_log'a tek JSON ile olur)
  --hedef parquet  → s3://islenmis/satis_atomik_parquet   (çıplak Parquet klasörü)

Yazma başlamadan hemen önce "YAZMA_BASLADI" basar; kes_deney.py bu satırı görünce işi Ctrl+C (SIGINT) ile keser.
--surum 1 ve 2 farklı içerik yazar (sürüm sütunu), böylece okunan verinin hangi yazmadan geldiği görülür.
"""
import argparse, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--hedef", required=True, choices=["delta", "parquet"])
ap.add_argument("--surum", type=int, default=1)
a = ap.parse_args()
spark = spark_ac(f"yarim-yazma-{a.hedef}")
YOL = tablo_yolu("atomik_delta") if a.hedef == "delta" else f"{S3}islenmis/satis_atomik_parquet"

df = tablo_oku(spark, "satislar").withColumn("yazma_surumu", F.lit(a.surum)).repartition(48)
print("YAZMA_BASLADI", a.hedef, a.surum, flush=True)
t0 = time.perf_counter()
w = df.write.mode("overwrite")
(w.format("delta").save(YOL) if a.hedef == "delta" else w.parquet(YOL))
print(f"YAZMA_BITTI {a.hedef} {time.perf_counter()-t0:.1f} s", flush=True)
spark.stop()
