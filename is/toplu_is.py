# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 2 (satış/stok) · grup B211210021

  ham JSON (s3://ham/satis/tarih=…/) → kirli veri sayımı → temizleme (karantina + düzeltme + tekrar ayıklama)
  → boyut tablolarıyla join (urunler, magazalar) → Parquet (s3://islenmis/satis/) → Delta (s3://tablolar/satis/satislar)
  → toplulaştırma: iki toplu sorumuz → Delta + küçük CSV (analiz/cikti/) → explain() planları (kanit/)

Toplu sorularımız:
  T1  Hangi ürünler/kategoriler en çok net ciro getiriyor, hangileri en çok iade ediliyor (iade oranı)?
  T2  Mağazaların cirosu haftanın gününe ve günün saatine göre nasıl değişiyor; m² başına en verimli mağaza hangisi?

Çalıştırma:
  docker compose exec spark spark-submit is/toplu_is.py            [--ui-bekle 30]
"""
import argparse, os, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa: F401,F403
from pyspark.sql import functions as F, Window

ap = argparse.ArgumentParser()
ap.add_argument("--ui-bekle", type=int, default=0, help="iş bitince Spark UI'ı kaç saniye açık tut (ekran görüntüsü için)")
a = ap.parse_args()

spark = spark_ac("toplu-satis")
ADIM = "Z5-toplu"
T0 = time.perf_counter()

# ── 1. Ham veriyi oku (şema elle verildi) ────────────────────────────────────────────────
ham = spark.read.schema(SEMA).json(HAM)
ham_satir = ham.count()
n_dosya, ham_bayt = dosya_say(spark, HAM)
olcum(ADIM, "ham_satir_sayisi", ham_satir, "satır", aciklama="JSON satırı (tekrarlar dahil)")
olcum(ADIM, "ham_dosya_sayisi", n_dosya, "dosya")
olcum(ADIM, "ham_json_boyutu", ham_bayt, "bayt")
olcum("Z1-olcek", "olay_basina_ortalama_bayt", ham_bayt / ham_satir, "bayt/olay", aciklama="ham JSONL toplam bayt ÷ satır")

# ── 2. Kirli veri sayımı (Z10): eksik alan ↔ boş değer ayrımı ham metinden yapılır ─────────
metin = spark.read.text(HAM)
sayimlar = []
for alan in ALANLAR:
    sayimlar += [F.sum(F.when(~F.col("value").contains(f'"{alan}":'), 1).otherwise(0)).alias(f"eksik_{alan}"),
                 F.sum(F.when(F.col("value").contains(f'"{alan}": null'), 1).otherwise(0)).alias(f"bos_{alan}")]
kirli = metin.agg(*sayimlar).first().asDict()
toplam_eksik = sum(v for k, v in kirli.items() if k.startswith("eksik_"))
toplam_bos = sum(v for k, v in kirli.items() if k.startswith("bos_"))
for k, v in sorted(kirli.items()):
    if v:
        olcum("Z10-kirli", k, v, "kayıt")
olcum("Z10-kirli", "eksik_alanli_kayit_toplam", toplam_eksik, "kayıt")
olcum("Z10-kirli", "bos_degerli_kayit_toplam", toplam_bos, "kayıt")

# ── 3. Temizleme ─────────────────────────────────────────────────────────────────────────
df = zaman_ekle(ham)

# 3a. Düzelt: birim_fiyat boşsa — her ürünün fiyatı veride sabit (ölçtük: ürün başına tek fiyat) → aynı ürünün
#     başka kayıtlarındaki fiyatla doldur. Fiyatı kurtarılabilen kaydı atmak, o ürünün cirosunu eksik gösterirdi.
fiyat_cesit = df.filter(F.col("birim_fiyat").isNotNull() & F.col("urun_id").isNotNull()).groupBy("urun_id") \
                .agg(F.countDistinct("birim_fiyat").alias("n")).agg(F.max("n")).first()[0]
olcum("Z10-kirli", "urun_basina_farkli_fiyat_sayisi_en_fazla", fiyat_cesit, "fiyat",
      aciklama="1 ise fiyat ürüne bağlı sabit → boş fiyat güvenle doldurulabilir")
fiyatlar = df.filter(F.col("birim_fiyat").isNotNull() & F.col("urun_id").isNotNull()).groupBy("urun_id") \
             .agg(F.first("birim_fiyat").alias("bilinen_fiyat"))
df = df.join(F.broadcast(fiyatlar), "urun_id", "left") \
       .withColumn("fiyat_duzeltildi", F.col("birim_fiyat").isNull() & F.col("bilinen_fiyat").isNotNull()) \
       .withColumn("birim_fiyat", F.coalesce("birim_fiyat", "bilinen_fiyat")).drop("bilinen_fiyat")

# 3b. Ayır: zorunlu alanı eksik/boş olan kayıt düzeltilemez → karantina tablosu (silinmez, incelenebilir)
sebep = F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(c)) for c in ZORUNLU],
                    F.when(F.col("tur").isNotNull() & ~F.col("tur").isin(TURLER), F.lit("tur_bilinmiyor")),
                    F.when(F.col("adet") <= 0, F.lit("adet<=0")))
df = df.withColumn("gecerli", gecerli_kosul()).cache()
karantina = df.filter(~F.col("gecerli")).withColumn("sebep", sebep).drop("gecerli")
gecerli = df.filter(F.col("gecerli")).drop("gecerli")

n_duzeltilen = df.filter(F.col("fiyat_duzeltildi") & F.col("gecerli")).count()
n_karantina = karantina.count()
olcum("Z10-kirli", "fiyati_duzeltilen_kayit", n_duzeltilen, "kayıt", aciklama="birim_fiyat ürünün bilinen fiyatıyla dolduruldu")
olcum("Z10-kirli", "karantinaya_alinan_kayit", n_karantina, "kayıt", aciklama="zorunlu alan eksik/boş")
tablo_yaz(karantina, "karantina")

# 3c. Tekrar: üretici aynı olayı aynen ikinci kez yazıyor. Kimlik = (siparis_id, olay_zamani).
n_gecerli = gecerli.count()
temiz = gecerli.dropDuplicates(["siparis_id", "olay_zamani"])
n_temiz = temiz.count()
ayni_id_farkli_icerik = (gecerli.dropDuplicates(ALANLAR).groupBy("siparis_id").count()
                         .filter("count > 1").count())
olcum("Z10-kirli", "ayiklanan_tekrar_olay", n_gecerli - n_temiz, "kayıt", aciklama="aynı (siparis_id, olay_zamani)")
olcum("Z10-kirli", "ayni_id_farkli_icerik", ayni_id_farkli_icerik, "siparis_id",
      aciklama="0 ise tekrarlar birebir aynı satır → atmak bilgi kaybettirmez")
olcum(ADIM, "temiz_olay_sayisi", n_temiz, "olay")

# ── 4. Boyut tablolarıyla join (küçük tablo → broadcast; plan explain-1.txt'te) ──────────────
urunler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "urunler.csv")
magazalar = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "magazalar.csv")
stok0 = spark.read.option("header", True).option("inferSchema", True).csv(BASLANGIC_STOK)

zengin = (temiz.join(urunler, "urun_id", "left").join(magazalar, "magaza_id", "left")
          .withColumn("tarih", F.to_date("zaman"))
          .withColumn("zaman_tr", F.from_utc_timestamp("zaman", "Europe/Istanbul"))
          .withColumn("saat_tr", F.hour("zaman_tr"))
          .withColumn("gun_no", ((F.dayofweek("zaman_tr") + 5) % 7) + 1)          # 1=Pzt … 7=Paz
          .withColumn("stok_degisim", stok_degisimi())
          .withColumn("ciro", ciro())
          .withColumn("maliyet_tutar", F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_maliyet"))
                                         .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_maliyet"))
                                         .otherwise(F.lit(0.0)))
          .drop("fiyat_duzeltildi"))

# ── 5. Parquet (islenmis) — tarih'e göre bölümlü; her gün TEK dosya (küçük dosya sorunu, Z4) ──
t0 = time.perf_counter()
zengin.repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
olcum(ADIM, "parquet_yazma_suresi", time.perf_counter() - t0, "s")
n_pq, pq_bayt = dosya_say(spark, PARQUET, ".parquet")
olcum("Z4-dosya", "islenmis_parquet_dosya_sayisi", n_pq, "dosya", aciklama="repartition(tarih) sonrası")
olcum("Z4-dosya", "islenmis_parquet_ortalama_dosya", pq_bayt / max(n_pq, 1) / 1e6, "MB")

# ── 6. Delta tablosu: satislar ───────────────────────────────────────────────────────────
t0 = time.perf_counter()
df.unpersist()                                                   # belleği boşalt (sürücü belleği sınırlı)
tablo_yaz(spark.read.parquet(PARQUET).repartition("tarih"), "satislar", bolum="tarih")   # görev başına tek gün → tek yazıcı
olcum(ADIM, "delta_yazma_suresi", time.perf_counter() - t0, "s")
satislar = tablo_oku(spark, "satislar")

# ── 7. Toplu sorular ─────────────────────────────────────────────────────────────────────
# T1: ürün özeti (sorgu satislar Delta tablosundan; kategori/marka zaten join edildi)
urun_ozet = (satislar.groupBy("urun_id", "kategori", "marka")
             .agg(F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
                  F.sum(F.when(F.col("tur") == "iade", F.col("adet")).otherwise(0)).alias("iade_adet"),
                  F.sum(F.when(F.col("tur") == "stok_girisi", F.col("adet")).otherwise(0)).alias("stok_giris_adet"),
                  F.round(F.sum("ciro"), 2).alias("net_ciro"),
                  F.round(F.sum("ciro") - F.sum("maliyet_tutar"), 2).alias("brut_kar"),
                  F.count("*").alias("olay_sayisi"))
             .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satis_adet"), 4)))

# T2: mağaza × haftanın günü × saat (TR) cirosu — magazalar boyutuyla join'li sorgu (planı yorumlanacak)
magaza_saat_sorgu = (spark.read.parquet(PARQUET).select("magaza_id", "urun_id", "tur", "adet", "birim_fiyat", "zaman", "tarih")
                     .filter(F.col("tur").isin("satis", "iade"))
                     .join(magazalar, "magaza_id")
                     .withColumn("zaman_tr", F.from_utc_timestamp("zaman", "Europe/Istanbul"))
                     .groupBy("magaza_id", "sehir", "metrekare",
                              (((F.dayofweek("zaman_tr") + 5) % 7) + 1).alias("gun_no"),
                              F.hour("zaman_tr").alias("saat_tr"))
                     .agg(F.round(F.sum(ciro()), 2).alias("ciro"), F.count("*").alias("islem"))
                     .orderBy(F.desc("ciro")))
plan_kaydet(magaza_saat_sorgu, "explain-1.txt",
            "T2 — mağaza × gün × saat cirosu (Parquet okuma + magazalar join + groupBy + orderBy)")
t0 = time.perf_counter()
magaza_saat = magaza_saat_sorgu.cache()
n_ms = magaza_saat.count()
olcum(ADIM, "T2_sorgu_suresi", time.perf_counter() - t0, "s", aciklama=f"{n_ms} satır sonuç")

t1_sorgu = urun_ozet.orderBy(F.desc("net_ciro"))
plan_kaydet(t1_sorgu, "explain-2.txt", "T1 — ürün özeti (Delta okuma + groupBy + orderBy)")
t0 = time.perf_counter()
urun_ozet = urun_ozet.cache()
urun_ozet.count()
olcum(ADIM, "T1_sorgu_suresi", time.perf_counter() - t0, "s")

magaza_ozet = (satislar.groupBy("magaza_id", "sehir", "metrekare")
               .agg(F.round(F.sum("ciro"), 2).alias("net_ciro"),
                    F.sum(F.when(F.col("tur") == "satis", 1).otherwise(0)).alias("satis_islem"),
                    F.sum(F.when(F.col("tur") == "iade", 1).otherwise(0)).alias("iade_islem"))
               .withColumn("m2_basina_ciro", F.round(F.col("net_ciro") / F.col("metrekare"), 2))
               .withColumn("iade_orani", F.round(F.col("iade_islem") / F.col("satis_islem"), 4)))
gunluk = (satislar.groupBy("tarih", "gun_no")
          .agg(F.round(F.sum("ciro"), 2).alias("net_ciro"), F.count("*").alias("olay")).orderBy("tarih"))
kategori_ozet = (urun_ozet.groupBy("kategori")
                 .agg(F.round(F.sum("net_ciro"), 2).alias("net_ciro"), F.sum("satis_adet").alias("satis_adet"),
                      F.sum("iade_adet").alias("iade_adet"))
                 .withColumn("iade_orani", F.round(F.col("iade_adet") / F.col("satis_adet"), 4)))
# Stokun toplu hattaki son hâli: başlangıç stoğu + geçmişteki bütün net hareket. Akış hattı bunun üstüne ekler.
stok_son = (stok0.join(satislar.groupBy("urun_id").agg(F.sum("stok_degisim").alias("net_hareket")), "urun_id", "left")
            .fillna(0, ["net_hareket"])
            .withColumn("stok", F.col("baslangic_stok") + F.col("net_hareket")))

urun_fiyat = temiz.groupBy("urun_id").agg(F.first("birim_fiyat").alias("birim_fiyat"))   # akış hattı boş fiyatı buradan doldurur
for ad, d in [("urun_fiyat", urun_fiyat), ("urun_ozet", urun_ozet), ("magaza_saat", magaza_saat), ("magaza_ozet", magaza_ozet),
              ("gunluk", gunluk), ("kategori_ozet", kategori_ozet), ("stok_son", stok_son)]:
    tablo_yaz(d, ad)
    os.makedirs(ANALIZ_CIKTI, exist_ok=True)
    d.toPandas().to_csv(os.path.join(ANALIZ_CIKTI, f"{ad}.csv"), index=False)
    print(f"  ✓ tablolar/satis/{ad}  +  analiz/cikti/{ad}.csv")

ilk = urun_ozet.orderBy(F.desc("net_ciro")).first()
olcum("T1", "en_cok_ciro_getiren_urun", ilk["urun_id"], "urun_id",
      aciklama=f"net ciro {ilk['net_ciro']:.0f} TL · kategori {ilk['kategori']}")
eni = magaza_ozet.orderBy(F.desc("m2_basina_ciro")).first()
olcum("T2", "m2_basina_en_verimli_magaza", eni["magaza_id"], "magaza_id",
      aciklama=f"{eni['m2_basina_ciro']:.0f} TL/m² · {eni['sehir']}")
n_negatif = stok_son.filter("stok < 0").count()
n_kritik = stok_son.filter(F.col("stok") < KRITIK_ESIK).count()
olcum("T-stok", "toplu_sonunda_kritik_urun", n_kritik, "ürün", aciklama=f"stok < {KRITIK_ESIK}")
olcum("T-stok", "toplu_sonunda_negatif_stok", n_negatif, "ürün")

olcum(ADIM, "toplam_is_suresi", time.perf_counter() - T0, "s")
if a.ui_bekle:
    print(f"Spark UI {a.ui_bekle} s açık: http://localhost:4040")
    time.sleep(a.ui_bekle)
spark.stop()
