# -*- coding: utf-8 -*-
"""Z7 — Delta Lake: ikinci yazma, DESCRIBE HISTORY, zaman yolculuğu (versionAsOf), OPTIMIZE ile küçük dosya birleştirme.

  sürüm 0: son gün HARİÇ 13 gün (overwrite)
  sürüm 1: son gün eklenir (append)      ← "yeni bir gün eklemek"
  sürüm 2: OPTIMIZE (dosya birleştirme)  ← Z4 küçük dosya sorununa tablo biçimindeki cevap

  docker compose exec spark spark-submit is/delta_deney.py   (önce toplu_is.py)
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

spark = spark_ac("delta-deney")
AD = "satislar_surumlu"
YOL = tablo_yolu(AD)
kaynak = tablo_oku(spark, "satislar")
son_gun = kaynak.agg(F.max("tarih")).first()[0]

# sürüm 0 — bilerek çok dosyalı yazıyoruz (her gün için birkaç dosya) ki OPTIMIZE'ın etkisi görünsün
kaynak.filter(F.col("tarih") < son_gun).repartition(32).write.format("delta").mode("overwrite") \
      .partitionBy("tarih").save(YOL)
# sürüm 1 — yeni gün
kaynak.filter(F.col("tarih") == son_gun).repartition(4).write.format("delta").mode("append").save(YOL)
detay1 = spark.sql(f"DESCRIBE DETAIL delta.`{YOL}`").first()
# sürüm 2 — OPTIMIZE
opt = spark.sql(f"OPTIMIZE delta.`{YOL}`").first()
detay2 = spark.sql(f"DESCRIBE DETAIL delta.`{YOL}`").first()

gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{YOL}`").select(
    "version", "timestamp", "operation", "operationParameters", "operationMetrics").orderBy("version")
satirlar = gecmis.collect()
with open(os.path.join(KANIT, "delta-history.txt"), "w", encoding="utf-8") as f:
    f.write(f"DESCRIBE HISTORY delta.`{YOL}`\n\n")
    for r in satirlar:
        f.write(f"sürüm {r['version']} · {r['timestamp']} · {r['operation']}\n"
                f"    parametreler: {dict(r['operationParameters'] or {})}\n"
                f"    metrikler:    {dict(r['operationMetrics'] or {})}\n")
gecmis.show(truncate=60)

n0 = spark.read.format("delta").option("versionAsOf", 0).load(YOL).count()
n1 = spark.read.format("delta").option("versionAsOf", 1).load(YOL).count()
n_son = spark.read.format("delta").load(YOL).count()
olcum("Z7-delta", "surum_sayisi", len(satirlar), "sürüm")
olcum("Z7-delta", "surum0_satir", n0, "satır", aciklama=f"{son_gun} hariç (versionAsOf 0 ile okundu)")
olcum("Z7-delta", "surum1_satir", n1, "satır", aciklama=f"{son_gun} eklendi")
olcum("Z7-delta", "guncel_satir", n_son, "satır", aciklama="OPTIMIZE satır sayısını değiştirmez")
olcum("Z7-delta", "optimize_oncesi_dosya", detay1["numFiles"], "dosya")
olcum("Z7-delta", "optimize_sonrasi_dosya", detay2["numFiles"], "dosya")
try:
    m = opt["metrics"]
    olcum("Z7-delta", "optimize_eklenen_silinen", f"{m['numFilesAdded']}/{m['numFilesRemoved']}", "dosya")
except Exception:
    pass
spark.stop()
