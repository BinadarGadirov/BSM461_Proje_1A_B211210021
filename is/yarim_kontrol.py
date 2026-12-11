# -*- coding: utf-8 -*-
"""Atomik yazma deneyinden sonra iki hedefin durumunu okur ve kanit/'a yazar.

  python: spark-submit is/yarim_kontrol.py --etiket <once|sonra|s3-sonra>
"""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
ap.add_argument("--adim", default="Z7-atomik")
a = ap.parse_args()
spark = spark_ac("yarim-kontrol")
beklenen = tablo_oku(spark, "satislar").count()
rapor = [f"## Atomik yazma kontrolü — {a.etiket}", f"beklenen tam satır sayısı: {beklenen}"]

D = tablo_yolu("atomik_delta")
try:
    d = spark.read.format("delta").load(D)
    n = d.count()
    surumler = [r[0] for r in d.select("yazma_surumu").distinct().collect()]
    tarihce = spark.sql(f"DESCRIBE HISTORY delta.`{D}`").select("version", "operation").orderBy("version").collect()
    rapor += [f"DELTA  : {n} satır · içindeki yazma_surumu değerleri {surumler} · tablo sürümleri "
              f"{[(r[0], r[1]) for r in tarihce]}"]
    olcum(a.adim, f"delta_okunan_satir_{a.etiket}", n, "satır", aciklama=f"yazma_surumu={surumler}")
except Exception as e:
    rapor.append(f"DELTA  : OKUNAMADI — {type(e).__name__}: {str(e)[:300]}")
    olcum(a.adim, f"delta_okunan_satir_{a.etiket}", "HATA", "-", aciklama=type(e).__name__)

P = f"{S3}islenmis/satis_atomik_parquet"
n_dosya, b = dosya_say(spark, P, ".parquet")
gecici = dosya_say(spark, P + "/_temporary")[0]        # yarım kalan görevlerin geçici dosyaları
basari = dosya_say(spark, P + "/_SUCCESS")[0]          # iş tamamlanınca yazılan işaret dosyası
try:
    p = spark.read.parquet(P)
    n = p.count()
    surumler = [r[0] for r in p.select("yazma_surumu").distinct().collect()]
    rapor.append(f"PARQUET: {n} satır · {n_dosya} parquet dosyası · _temporary altında {gecici} dosya · "
                 f"_SUCCESS {'var' if basari else 'YOK'} · yazma_surumu {surumler}")
    olcum(a.adim, f"parquet_okunan_satir_{a.etiket}", n, "satır",
          aciklama=f"{n_dosya} dosya · _temporary {gecici} · _SUCCESS {basari} · surum={surumler}")
except Exception as e:
    rapor.append(f"PARQUET: OKUNAMADI — {type(e).__name__}: {str(e)[:300]} · {n_dosya} dosya · _temporary {gecici} · _SUCCESS {basari}")
    olcum(a.adim, f"parquet_okunan_satir_{a.etiket}", "HATA", "-",
          aciklama=f"{type(e).__name__} · {n_dosya} dosya · _temporary {gecici}")

metin = "\n".join(rapor) + "\n\n"
print(metin)
with open(os.path.join(KANIT, "atomik-deney.txt"), "a", encoding="utf-8") as f:
    f.write(metin)
spark.stop()
