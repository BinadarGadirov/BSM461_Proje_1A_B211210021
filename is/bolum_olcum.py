# -*- coding: utf-8 -*-
"""Z3 — bölüm anahtarı adayları, sıcak nokta, tuzlama (önce/sonra), tekrarın sonuca etkisi.

  docker compose exec spark spark-submit is/bolum_olcum.py   (önce toplu_is.py)
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

spark = spark_ac("bolum-olcum", spark__sql__adaptive__enabled="false",
                 spark__sql__autoBroadcastJoinThreshold="-1")
BOLUM = 8
TEKRAR = 3
df = tablo_oku(spark, "satislar").cache()
toplam = df.count()


def dagilim(anahtar_ifade, ad):
    """En büyük anahtarın payı ve 8 bölüme hash ile dağıtınca en dolu bölüm ÷ ortalama."""
    d = df.withColumn("_k", anahtar_ifade)
    ust = d.groupBy("_k").count().orderBy(F.desc("count")).first()
    farkli = d.select("_k").distinct().count()
    b = d.groupBy(F.expr(f"pmod(hash(_k), {BOLUM})").alias("b")).count().collect()
    sayilar = [r["count"] for r in b] + [0] * (BOLUM - len(b))
    oran = max(sayilar) / (toplam / BOLUM)
    olcum("Z3-bolum", f"{ad}_farkli_anahtar", farkli, "anahtar")
    olcum("Z3-bolum", f"{ad}_en_buyuk_anahtar_payi", 100 * ust["count"] / toplam, "%", aciklama=f"anahtar={ust['_k']}")
    olcum("Z3-bolum", f"{ad}_en_dolu_bolum_bolu_ortalama", oran, "kat", aciklama=f"{BOLUM} bölüm, hash")
    return oran


for ad, ifade in [("urun_id", F.col("urun_id").cast("string")),
                  ("magaza_id", F.col("magaza_id").cast("string")),
                  ("tarih", F.col("tarih").cast("string")),
                  ("siparis_id", F.col("siparis_id")),
                  ("urun_magaza", F.concat_ws("-", "urun_id", "magaza_id"))]:
    dagilim(ifade, ad)

# ── Tuzlama: urun_id + rastgele tuz (0..7). Tuzlanmış anahtarla dağılım ve sort-merge join süresi ──
# tuz deterministik: siparis_id'nin hash'i (rastgele gibi dağılır, ama yeniden çalıştırmada aynı sonuç verir)
for n_tuz in (8, 32):
    dagilim(F.concat_ws("-", F.col("urun_id"), F.expr(f"pmod(hash(siparis_id), {n_tuz})")), f"urun_id_tuz{n_tuz}")
N_TUZ = 32                                                 # ölçüm: 8 tuz sıcak ürünü yeterince bölmüyor
TUZ = F.expr(f"pmod(hash(siparis_id), {N_TUZ})")

urunler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "urunler.csv")


def join_tuzsuz():
    (df.select("urun_id", "ciro").repartition(BOLUM, "urun_id").join(urunler, "urun_id")
       .groupBy("kategori").agg(F.sum("ciro")).collect())


tuzlar = spark.range(N_TUZ).withColumnRenamed("id", "tuz")
urunler_tuzlu = urunler.crossJoin(tuzlar)                  # küçük tarafı N_TUZ kez çoğalt


def join_tuzlu():
    (df.select("urun_id", "ciro", TUZ.cast("long").alias("tuz"))
       .repartition(BOLUM, "urun_id", "tuz").join(urunler_tuzlu, ["urun_id", "tuz"])
       .groupBy("kategori").agg(F.sum("ciro")).collect())


s1 = sure_olc(join_tuzsuz, TEKRAR)
s2 = sure_olc(join_tuzlu, TEKRAR)
olcum("Z3-bolum", "join_suresi_tuzsuz", ort(s1), "s", TEKRAR, "urun_id ile sort-merge join, 8 bölüm, AQE kapalı")
olcum("Z3-bolum", "join_suresi_tuzlu", ort(s2), "s", TEKRAR, f"urun_id+tuz(0..{N_TUZ-1})")

# ── Tekrar eden olaylar sonucu değiştiriyor mu? (ham, temizlenmemiş geçerli kayıtlar üzerinden) ──
ham = zaman_ekle(spark.read.schema(SEMA).json(HAM)).filter(gecerli_kosul())
ham_ciro = ham.agg(F.sum(ciro())).first()[0]
temiz_ciro = ham.dropDuplicates(["siparis_id", "olay_zamani"]).agg(F.sum(ciro())).first()[0]
olcum("Z3-idempotent", "ciro_tekrarlar_dahil", ham_ciro, "TL")
olcum("Z3-idempotent", "ciro_tekrarlar_ayiklanmis", temiz_ciro, "TL")
olcum("Z3-idempotent", "tekrarin_ciroya_etkisi", 100 * (ham_ciro - temiz_ciro) / temiz_ciro, "%",
      aciklama="tekrar ayıklanmasaydı ciro bu kadar fazla görünürdü")
ham_stok = ham.agg(F.sum(stok_degisimi())).first()[0]
temiz_stok = ham.dropDuplicates(["siparis_id", "olay_zamani"]).agg(F.sum(stok_degisimi())).first()[0]
olcum("Z3-idempotent", "stok_hareketi_farki", ham_stok - temiz_stok, "adet",
      aciklama="tekrarlar sayılsaydı toplam stok bu kadar yanlış olurdu")
spark.stop()
