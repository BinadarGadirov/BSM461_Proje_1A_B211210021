# -*- coding: utf-8 -*-
"""Akış deneylerinin sayımı (Z8 watermark deneyi, yeniden başlatma, Z11 kırılma).

Kafka konusundaki her mesajı BAŞTAN SONA toplu okur, "beklenen" sayıları çıkarır ve akış işinin Delta çıktısıyla
karşılaştırır:
  gönderilen (üretici yazdı, tekrar hariç)  ·  Kafka'daki mesaj (tekrar dahil)  ·  geçerli  ·  tekil geçerli
  ciro çıktısındaki olay toplamı  →  sayıma girmeyen = tekil geçerli − çıktı  (watermark'ın attıkları)
  stok çıktısındaki olay toplamı  →  stok için kayıp (0 olmalı)
Ayrıca konu bölümlerinin doluluğu (anahtar urun_id → sıcak bölüm) ve geç olay oranı/gecikmesi ölçülür.

  docker compose exec spark spark-submit is/olc_akis.py --konu satislar-wm-kart --etiket wm-kart [--gonderilen 9000]
"""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True)
ap.add_argument("--etiket", required=True)
ap.add_argument("--gonderilen", type=int, default=None, help="üreticinin '✓ toplam N olay' satırındaki N")
ap.add_argument("--adim", default="Z8-akis")
ap.add_argument("--aciklama", default="")
a = ap.parse_args()
spark = spark_ac(f"olc-{a.etiket}")
A, E = a.adim, a.etiket

k = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", a.konu)
     .option("startingOffsets", "earliest").option("endingOffsets", "latest").load().cache())
n_mesaj = k.count()
bolumler = sorted((r["partition"], r["count"]) for r in k.groupBy("partition").count().collect())
o = zaman_ekle(k.select(F.from_json(F.col("value").cast("string"), SEMA_DDL).alias("o"),
                        F.col("timestamp").alias("kafka_zamani")).select("o.*", "kafka_zamani"))
gecerli = o.filter(gecerli_kosul())
n_gecerli = gecerli.count()
tekil = gecerli.dropDuplicates(["siparis_id", "olay_zamani"]).cache()
n_tekil = tekil.count()
gec = tekil.withColumn("gecikme_s", F.col("kafka_zamani").cast("double") - F.col("zaman").cast("double"))
g = gec.agg(F.sum(F.when(F.col("gecikme_s") > 20, 1).otherwise(0)).alias("gec"),
            F.max("gecikme_s").alias("en_fazla")).first()

if a.gonderilen is not None:
    olcum(A, f"{E}_uretici_gonderilen", a.gonderilen, "olay", aciklama="üretici çıktısı; tekrarlar hariç")
olcum(A, f"{E}_kafka_mesaj", n_mesaj, "mesaj", aciklama="tekrarlar dahil")
olcum(A, f"{E}_kirli_atilan", n_mesaj - n_gecerli, "mesaj", aciklama="zorunlu alanı eksik/boş")
olcum(A, f"{E}_tekrar", n_gecerli - n_tekil, "mesaj", aciklama="aynı (siparis_id, olay_zamani)")
olcum(A, f"{E}_tekil_gecerli_beklenen", n_tekil, "olay")
olcum(A, f"{E}_gec_olay_orani", 100 * (g["gec"] or 0) / max(n_tekil, 1), "%",
      aciklama=f"Kafka'ya varışı olay zamanından >20 s sonra · en fazla {g['en_fazla'] or 0:.0f} s")
if n_mesaj:
    ort_b = n_mesaj / 6 if len(bolumler) == 6 else n_mesaj / max(len(bolumler), 1)
    olcum(A, f"{E}_bolum_dolulugu", " ".join(f"{p}:{c}" for p, c in bolumler), "mesaj",
          aciklama=f"en dolu ÷ ortalama = {max(c for _, c in bolumler) / ort_b:.2f}")

for sorgu in ["ciro", "stok"]:
    yol = f"{S3}tablolar/satis/akis/{E}/{sorgu}"
    try:
        cikti = (spark.read.parquet(yol) if YEREL else spark.read.format("delta").load(yol))
        n_cikti = cikti.agg(F.sum("olay_sayisi")).first()[0] or 0
        fark = n_tekil - n_cikti
        olcum(A, f"{E}_{sorgu}_ciktidaki_olay", n_cikti, "olay")
        olcum(A, f"{E}_{sorgu}_sayima_girmeyen", fark, "olay",
              aciklama=f"%{100*fark/max(n_tekil,1):.3f} · (−) ise fazla sayım {a.aciklama}".strip())
        if sorgu == "ciro":
            os.makedirs(ANALIZ_CIKTI, exist_ok=True)
            cikti.orderBy("pencere_bas", "magaza_id").toPandas().to_csv(
                os.path.join(ANALIZ_CIKTI, f"akis_ciro_{E}.csv"), index=False)
    except Exception as e:
        olcum(A, f"{E}_{sorgu}_ciktidaki_olay", "YOK", "-", aciklama=f"çıktı okunamadı: {type(e).__name__}")
spark.stop()
