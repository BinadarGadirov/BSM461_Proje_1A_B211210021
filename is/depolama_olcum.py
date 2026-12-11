# -*- coding: utf-8 -*-
"""Z2 (dosya biçimi) + Z4 (nesne deposu, küçük dosya) ölçümleri — sonuçlar kanit/olcumler.csv

  1. JSON şema çıkarımı ↔ elle şema: okuma süresi
  2. JSON ↔ Parquet (snappy / zstd / gzip): boyut, yazma süresi, aynı sorgunun süresi (3 tekrar, ısınma hariç)
  3. Küçük dosya problemi: aynı veri 14 dosya ↔ ~2.800 dosya: listeleme ve okuma süresi

  docker compose exec spark spark-submit is/depolama_olcum.py   (önce toplu_is.py çalışmış olmalı)
"""
import os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

spark = spark_ac("depolama-olcum")
TEKRAR = 3
BICIM = f"{S3}islenmis/_bicim/"

# ── 1. Şema çıkarımı ↔ elle şema ─────────────────────────────────────────────────────────
s = sure_olc(lambda: spark.read.json(HAM).count(), TEKRAR, isinma=False)
olcum("Z2-bicim", "json_okuma_sema_cikarimli", ort(s), "s", TEKRAR, "read.json(HAM).count() — şema çıkarımı + okuma")
s = sure_olc(lambda: spark.read.schema(SEMA).json(HAM).count(), TEKRAR, isinma=False)
olcum("Z2-bicim", "json_okuma_sema_elle", ort(s), "s", TEKRAR, "read.schema(SEMA).json(HAM).count()")

# ── 2. JSON ↔ Parquet kodekleri ───────────────────────────────────────────────────────────
ham = spark.read.schema(SEMA).json(HAM)
n_json, b_json = dosya_say(spark, HAM)
olcum("Z2-bicim", "boyut_json", b_json / 1e6, "MB", aciklama=f"{n_json} dosya, ham JSONL")


def sorgu(df):
    """Karşılaştırma sorgusu: satışların mağaza başına cirosu (2 sütun + filtre + groupBy)."""
    return (df.filter(F.col("tur") == "satis").groupBy("magaza_id")
              .agg(F.sum(F.col("adet") * F.col("birim_fiyat")).alias("ciro")).collect())


s = sure_olc(lambda: sorgu(spark.read.schema(SEMA).json(HAM)), TEKRAR)
olcum("Z2-bicim", "sorgu_suresi_json", ort(s), "s", TEKRAR, "mağaza başına satış cirosu")
json_sorgu = ort(s)

for kodek in ["snappy", "zstd", "gzip"]:
    yol = BICIM + kodek
    t0 = time.perf_counter()
    ham.repartition(n_json).write.mode("overwrite").option("compression", kodek).parquet(yol)
    yazma = time.perf_counter() - t0
    n, b = dosya_say(spark, yol, ".parquet")
    s = sure_olc(lambda: sorgu(spark.read.parquet(yol)), TEKRAR)
    tam = sure_olc(lambda: spark.read.parquet(yol).select(*ALANLAR).write.format("noop").mode("overwrite").save(), TEKRAR)
    olcum("Z2-bicim", f"boyut_parquet_{kodek}", b / 1e6, "MB", aciklama=f"{n} dosya · JSON'un %{100*b/b_json:.1f}'i")
    olcum("Z2-bicim", f"yazma_suresi_parquet_{kodek}", yazma, "s")
    olcum("Z2-bicim", f"sorgu_suresi_parquet_{kodek}", ort(s), "s", TEKRAR,
          f"aynı sorgu · JSON'dan {json_sorgu/ort(s):.1f} kat hızlı")
    olcum("Z2-bicim", f"tam_okuma_suresi_parquet_{kodek}", ort(tam), "s", TEKRAR, "7 sütunun hepsi (noop yazıcı)")

# ── 3. Küçük dosya problemi (Z4) ─────────────────────────────────────────────────────────
temiz = spark.read.parquet(PARQUET)
KUCUK = f"{S3}islenmis/_kucuk_dosya/"
t0 = time.perf_counter()
temiz.repartition(200).write.mode("overwrite").partitionBy("tarih").parquet(KUCUK)      # her görev her güne yazar
olcum("Z4-dosya", "kucuk_dosya_yazma_suresi", time.perf_counter() - t0, "s", aciklama="repartition(200)+partitionBy(tarih)")
for ad, yol in [("birlesik_14", PARQUET), ("kucuk_200x14", KUCUK)]:
    n, b = dosya_say(spark, yol, ".parquet")
    liste = [listeleme_suresi(spark, yol)[0] for _ in range(TEKRAR)]
    oku = sure_olc(lambda: spark.read.parquet(yol).agg(F.sum("ciro")).collect(), TEKRAR)
    olcum("Z4-dosya", f"{ad}_dosya_sayisi", n, "dosya")
    olcum("Z4-dosya", f"{ad}_ortalama_dosya_boyutu", b / max(n, 1) / 1e3, "KB")
    olcum("Z4-dosya", f"{ad}_listeleme_suresi", ort(liste), "s", TEKRAR, "S3 özyinelemeli listeleme")
    olcum("Z4-dosya", f"{ad}_okuma_toplama_suresi", ort(oku), "s", TEKRAR, "sum(ciro)")

spark.stop()
