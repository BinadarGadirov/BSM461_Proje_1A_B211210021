# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Şablon 2 (satış/stok) · grup B211210021

Kafka (satislar, 6 bölüm, anahtar urun_id) → Spark Structured Streaming → iki sorgu → Delta + MongoDB (pano)

Akış sorularımız:
  A1 (eşik)   Hangi ürünün stoku kritik eşiğin (25 adet) altına düştü?   → sorgu "stok"
              anlık stok = başlangıç stoğu + akıştaki net hareket (satış −, iade +, stok girişi +)
              Pencere YOK: stok bir toplamdır; geç gelen olay da stoğa girmek ZORUNDA (watermark yalnızca
              tekrar ayıklama durumunu sınırlar, 10 dk ≫ kartımızdaki en fazla 2 dk gecikme → geç olay atılmaz).
  A2 (eğilim) Mağaza başına 5 dakikalık ciro ve sıralaması                 → sorgu "ciro"
              sabit (tumbling) 5 dk pencere + watermark (varsayılan 2 dk + pay → '150 seconds')

Teslim garantisi: checkpoint (Kafka ofsetleri + durum) + foreachBatch içinde ANAHTARA GÖRE MERGE (idempotent)
→ yeniden çalıştırılan yığın aynı satırları aynı değerle yeniden yazar: sonuç tam bir kez (raporda §8).
Tekrar eden olaylar: dropDuplicatesWithinWatermark(siparis_id, olay_zamani).

  docker compose exec spark spark-submit is/akis_satis.py --etiket ana
  seçenekler: --konu satislar --watermark "150 seconds" --pencere "5 minutes" --tetik "15 seconds"
              --baslangic earliest|latest --sure 0 (sn; 0=sonsuz) --mongo-yok
"""
import argparse, json, os, sys, time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--konu", default="satislar")
ap.add_argument("--etiket", default="ana", help="çıktı ve checkpoint klasörü adı (deneyleri ayırır)")
ap.add_argument("--watermark", default="150 seconds")
ap.add_argument("--pencere", default="5 minutes")
ap.add_argument("--tetik", default="15 seconds")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra düzgünce dursun (0 = Ctrl+C'ye kadar)")
ap.add_argument("--mongo-yok", action="store_true")
ap.add_argument("--checkpoint-ek", default="", help="kontrol deneyi: farklı checkpoint (ör. 'yeni')")
a = ap.parse_args()

spark = spark_ac(f"akis-{a.etiket}", spark__sql__shuffle__partitions="4",
                 spark__sql__streaming__stateStore__stateSchemaCheck="false")
CIKTI = f"{S3}tablolar/satis/akis/{a.etiket}/"
CP = f"{S3}islenmis/_checkpoint/satis/{a.etiket}{a.checkpoint_ek}/"
ILERLEME = os.path.join(KANIT, "akis", f"{a.etiket}-ilerleme.jsonl")
GECIKME = os.path.join(KANIT, "akis", f"{a.etiket}-gecikme.jsonl")
DUR = os.path.join(KANIT, "akis", f"{a.etiket}.dur")      # bu dosya oluşunca iş düzgünce durur (deney betiği)
os.makedirs(os.path.dirname(ILERLEME), exist_ok=True)
if os.path.exists(DUR):
    os.remove(DUR)

# ── Statik tablolar: başlangıç stoğu ve ürün fiyatı (boş fiyatı doldurmak için) ─────────────
taban = spark.read.option("header", True).option("inferSchema", True).csv(BASLANGIC_STOK) \
             .select("urun_id", F.col("baslangic_stok").alias("taban_stok")).cache()
try:
    fiyat = tablo_oku(spark, "urun_fiyat").select("urun_id", F.col("birim_fiyat").alias("bilinen_fiyat")).cache()
    fiyat.count()
except Exception:
    fiyat = None
    print("ℹ️  urun_fiyat tablosu yok (toplu_is.py çalışmamış) — boş fiyatlı satırlar ciroya 0 TL girer")

# ── MongoDB (servis deposu) — pano buradan okur ────────────────────────────────────────────
mongo = None
if not a.mongo_yok:
    try:
        from pymongo import MongoClient, UpdateOne
        mongo = MongoClient(MONGO, serverSelectionTimeoutMS=3000)["bsm461"]
        mongo.command("ping")
        mongo.stok_anlik.create_index("kritik")
        mongo.ciro_pencere.create_index([("pencere_bas", -1), ("ciro", -1)])
    except Exception as e:
        print("⚠️  MongoDB'ye bağlanılamadı, yalnızca Delta'ya yazılacak:", e)
        mongo = None

# ── Kaynak: Kafka ──────────────────────────────────────────────────────────────────────────
def kaynak():
    if os.environ.get("BSM_TEST_KAYNAK"):            # yalnızca yerel kod denemesi: Kafka yerine klasör
        ham = spark.readStream.text(os.environ["BSM_TEST_KAYNAK"]).withColumn("timestamp", F.current_timestamp())
    else:
      ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", a.konu)
           .option("startingOffsets", a.baslangic)      # checkpoint varsa YOK SAYILIR: kaldığı ofsetten devam
           .load())
    o = (ham.select(F.from_json(F.col("value").cast("string"), SEMA_DDL).alias("o"),
                    F.col("timestamp").alias("kafka_zamani"))
            .select("o.*", "kafka_zamani"))
    o = zaman_ekle(o).filter(gecerli_kosul())                       # kirli kayıt (zorunlu alan yok) atılır
    if fiyat is not None:
        o = (o.join(F.broadcast(fiyat), "urun_id", "left")
              .withColumn("birim_fiyat", F.coalesce("birim_fiyat", "bilinen_fiyat")).drop("bilinen_fiyat"))
    return o.fillna({"birim_fiyat": 0.0})


def delta_merge(df, ad, anahtar):
    """Yığını Delta tablosuna anahtara göre MERGE eder — aynı yığın iki kez gelirse sonuç değişmez."""
    yol = CIKTI + ad
    oturum = df.sparkSession
    if YEREL:
        df.write.mode("append").parquet(yol); return
    try:
        oturum.read.format("delta").load(yol).limit(0).collect()
        var = True
    except Exception:
        var = False
    if not var:
        df.write.format("delta").mode("overwrite").save(yol)
        return
    gorunum = f"yigin_{ad}"
    df.createOrReplaceTempView(gorunum)
    kosul = " AND ".join(f"t.{k} = s.{k}" for k in anahtar)
    oturum.sql(f"MERGE INTO delta.`{yol}` t USING {gorunum} s ON {kosul} "
               f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")


def gecikme_yaz(df, sorgu, bid, n):
    """Yığındaki en yeni olayın zamanı ile yazmanın bittiği an arasındaki fark (uyarı süresi şartı: ≤ 120 s)."""
    en_yeni = df.agg(F.max(F.col("son_olay").cast("double"))).first()[0]     # epoch sn (saat diliminden bağımsız)
    if en_yeni is None:
        return
    simdi = time.time()
    with open(GECIKME, "a", encoding="utf-8") as f:
        f.write(json.dumps({"sorgu": sorgu, "yigin": bid, "satir": n,
                            "yazildi": datetime.fromtimestamp(simdi, timezone.utc).isoformat(),
                            "en_yeni_olay": datetime.fromtimestamp(en_yeni, timezone.utc).isoformat(),
                            "olaydan_yazmaya_s": round(simdi - en_yeni, 2)}) + "\n")


# ── A1: stok ───────────────────────────────────────────────────────────────────────────────
def stok_yaz(df, bid):
    df = (df.join(F.broadcast(taban), "urun_id", "left").fillna({"taban_stok": 0})
            .withColumn("stok", F.col("taban_stok") + F.col("akis_hareket"))
            .withColumn("kritik", F.col("stok") < F.lit(KRITIK_ESIK))
            .withColumn("yigin", F.lit(bid)).cache())
    satirlar = df.collect()
    if not satirlar:
        return
    delta_merge(df, "stok", ["urun_id"])
    if mongo is not None:
        try:
            simdi = datetime.now(timezone.utc)
            mongo.stok_anlik.bulk_write([UpdateOne({"_id": int(r["urun_id"])}, {"$set": {
                "stok": int(r["stok"]), "kritik": bool(r["kritik"]), "akis_hareket": int(r["akis_hareket"]),
                "olay_sayisi": int(r["olay_sayisi"]), "son_olay": r["son_olay"], "guncellendi": simdi,
                "etiket": a.etiket}}, upsert=True) for r in satirlar])
            kritik = [r for r in satirlar if r["kritik"]]
            if kritik:      # uyarı kimliği yığına bağlı → yığın tekrar işlenirse aynı belge yeniden yazılır
                mongo.uyarilar.bulk_write([UpdateOne({"_id": f"{a.etiket}-{bid}-{r['urun_id']}"}, {"$set": {
                    "urun_id": int(r["urun_id"]), "stok": int(r["stok"]), "olay_zamani": r["son_olay"],
                    "uyari_zamani": simdi, "etiket": a.etiket}}, upsert=True) for r in kritik])
        except Exception as e:
            print("Mongo yazılamadı (stok):", str(e)[:200])
    gecikme_yaz(df, "stok", bid, len(satirlar))
    df.unpersist()


olay = kaynak()
stok_akis = (olay.withWatermark("zaman", "10 minutes")
             .dropDuplicatesWithinWatermark(["siparis_id", "olay_zamani"])
             .groupBy("urun_id")
             .agg(F.sum(stok_degisimi()).cast("long").alias("akis_hareket"),
                  F.count("*").alias("olay_sayisi"), F.max("zaman").alias("son_olay")))


# ── A2: mağaza başına 5 dk ciro ──────────────────────────────────────────────────────────────
def ciro_yaz(df, bid):
    df = (df.select(F.col("pencere.start").alias("pencere_bas"), F.col("pencere.end").alias("pencere_bit"),
                    "magaza_id", F.round("ciro", 2).alias("ciro"), "satis_adet", "olay_sayisi", "son_olay")
            .withColumn("yigin", F.lit(bid)).cache())
    satirlar = df.collect()
    if not satirlar:
        return
    delta_merge(df, "ciro", ["pencere_bas", "magaza_id"])
    if mongo is not None:
        try:
            mongo.ciro_pencere.bulk_write([UpdateOne(
                {"_id": f"{a.etiket}|{r['pencere_bas'].isoformat()}|{r['magaza_id']}"},
                {"$set": {"pencere_bas": r["pencere_bas"], "pencere_bit": r["pencere_bit"],
                          "magaza_id": int(r["magaza_id"]), "ciro": float(r["ciro"]),
                          "satis_adet": int(r["satis_adet"]), "olay_sayisi": int(r["olay_sayisi"]),
                          "etiket": a.etiket}}, upsert=True) for r in satirlar])
        except Exception as e:
            print("Mongo yazılamadı (ciro):", str(e)[:200])
    gecikme_yaz(df, "ciro", bid, len(satirlar))
    df.unpersist()


ciro_akis = (kaynak().withWatermark("zaman", a.watermark)
             .dropDuplicatesWithinWatermark(["siparis_id", "olay_zamani"])
             .groupBy(F.window("zaman", a.pencere).alias("pencere"), "magaza_id")
             .agg(F.sum(ciro()).alias("ciro"),
                  F.sum(F.when(F.col("tur") == "satis", F.col("adet")).otherwise(0)).alias("satis_adet"),
                  F.count("*").alias("olay_sayisi"), F.max("zaman").alias("son_olay")))

s1 = (stok_akis.writeStream.queryName("stok").outputMode("update").foreachBatch(stok_yaz)
      .option("checkpointLocation", CP + "stok").trigger(processingTime=a.tetik).start())
s2 = (ciro_akis.writeStream.queryName("ciro").outputMode("update").foreachBatch(ciro_yaz)
      .option("checkpointLocation", CP + "ciro").trigger(processingTime=a.tetik).start())
print(f"AKIS_HAZIR etiket={a.etiket} konu={a.konu} watermark={a.watermark} pencere={a.pencere} "
      f"tetik={a.tetik} cikti={CIKTI}", flush=True)

# ── İzleme: her 10 sn'de iki sorgunun son ilerleme raporu kanit/akis/<etiket>-ilerleme.jsonl'e ──
bas = time.time()
goruldu = set()
try:
    while any(q.isActive for q in (s1, s2)):
        time.sleep(10)
        with open(ILERLEME, "a", encoding="utf-8") as f:
            for q in (s1, s2):
              for p in q.recentProgress:                      # son 100 yığının hepsi; görülmeyenleri yaz
                if p and (q.name, p["batchId"]) not in goruldu:
                    goruldu.add((q.name, p["batchId"]))
                    f.write(json.dumps({"sorgu": q.name, "yigin": p["batchId"], "zaman": p["timestamp"],
                                        "girdi_satir": p["numInputRows"],
                                        "girdi_hiz": p.get("inputRowsPerSecond"),
                                        "islem_hiz": p.get("processedRowsPerSecond"),
                                        "sure_ms": p.get("durationMs", {}),
                                        "watermark": p.get("eventTime", {}).get("watermark"),
                                        "durum": [{"satir": s.get("numRowsTotal"),
                                                   "gec_atilan": s.get("numRowsDroppedByWatermark")}
                                                  for s in p.get("stateOperators", [])],
                                        "kaynak": [{"bas": s.get("startOffset"), "son": s.get("endOffset")}
                                                   for s in p.get("sources", [])]},
                                       ensure_ascii=False, default=str) + "\n")
        if os.path.exists(DUR):
            print("AKIS_DUR_ISTENDI — durdurma dosyası görüldü, sorgular düzgünce durduruluyor", flush=True)
            break
        if a.sure and time.time() - bas > a.sure:
            print("AKIS_SURE_DOLDU — sorgular düzgünce durduruluyor", flush=True)
            break
        for q in (s1, s2):
            if q.exception():
                print("SORGU HATASI", q.name, q.exception(), flush=True)
                raise SystemExit(2)
except KeyboardInterrupt:
    pass
for q in (s1, s2):
    q.stop()
print("AKIS_BITTI", flush=True)
spark.stop()
