# -*- coding: utf-8 -*-
"""Z5 — ölçümlü performans kararı. Aynı veri, aynı sorgu (T2: mağaza × gün × saat cirosu), her biri 3 tekrar.

  Deney A: join stratejisi  — broadcast hash join  ↔  sort-merge join (autoBroadcastJoinThreshold=-1)
  Deney B: shuffle bölüm sayısı — 200 (Spark varsayılanı)  ↔  8 (kitteki ayar)  [AQE kapalı: etkisi gizlenmesin]

  docker compose exec spark spark-submit is/performans.py [--ui-bekle 40]
"""
import argparse, json, os, sys, time, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pyspark.sql import functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--ui-bekle", type=int, default=0)
a = ap.parse_args()
spark = spark_ac("performans-T2")
TEKRAR = 3
magazalar = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT + "magazalar.csv")


def t2(join_ipucu=None):
    m = F.broadcast(magazalar) if join_ipucu == "broadcast" else magazalar
    return (spark.read.parquet(PARQUET).select("magaza_id", "tur", "adet", "birim_fiyat", "zaman").filter(F.col("tur").isin("satis", "iade"))
            .join(m, "magaza_id")
            .withColumn("zaman_tr", F.from_utc_timestamp("zaman", "Europe/Istanbul"))
            .groupBy("magaza_id", "sehir", "metrekare", F.dayofweek("zaman_tr").alias("gun"),
                     F.hour("zaman_tr").alias("saat"))
            .agg(F.sum(ciro()).alias("ciro")).orderBy(F.desc("ciro")))


def calistir(df):
    df.write.format("noop").mode("overwrite").save()


def ayarla(**k):
    for a_, v in k.items():
        spark.conf.set(a_.replace("__", "."), v)


sonuc = {}
# Deney A — join stratejisi (AQE açık, varsayılan ayarlar)
ayarla(spark__sql__adaptive__enabled="true", spark__sql__shuffle__partitions="8")
ayarla(spark__sql__autoBroadcastJoinThreshold="-1")
plan_kaydet(t2(), "explain-3-sortmerge.txt", "Deney A — sort-merge join (broadcast kapalı)")
s_smj = sure_olc(lambda: calistir(t2()), TEKRAR)
ayarla(spark__sql__autoBroadcastJoinThreshold=str(10 * 1024 * 1024))
plan_kaydet(t2("broadcast"), "explain-4-broadcast.txt", "Deney A — broadcast hash join")
s_bc = sure_olc(lambda: calistir(t2("broadcast")), TEKRAR)
olcum("Z5-performans", "A_sortmerge_join_sure", ort(s_smj), "s", TEKRAR, " / ".join(f"{x:.2f}" for x in s_smj))
olcum("Z5-performans", "A_broadcast_join_sure", ort(s_bc), "s", TEKRAR, " / ".join(f"{x:.2f}" for x in s_bc))
olcum("Z5-performans", "A_hizlanma", ort(s_smj) / ort(s_bc), "kat", aciklama="sort-merge ÷ broadcast")

# Deney B — shuffle bölüm sayısı (AQE kapalı)
ayarla(spark__sql__adaptive__enabled="false")
for n in ["200", "8"]:
    ayarla(spark__sql__shuffle__partitions=n)
    s = sure_olc(lambda: calistir(t2("broadcast")), TEKRAR)
    sonuc[n] = s
    olcum("Z5-performans", f"B_shuffle_{n}_bolum_sure", ort(s), "s", TEKRAR, " / ".join(f"{x:.2f}" for x in s))
olcum("Z5-performans", "B_hizlanma", ort(sonuc["200"]) / ort(sonuc["8"]), "kat", aciklama="200 ÷ 8 bölüm")
ayarla(spark__sql__adaptive__enabled="true", spark__sql__shuffle__partitions="8")

# Spark UI'nın REST API'sinden aşama ve görev süresi dağılımı (ekran görüntüsünü destekleyen sayısal kanıt)
try:
    uyg = spark.sparkContext.applicationId
    taban = f"http://localhost:4040/api/v1/applications/{uyg}"
    asamalar = json.load(urllib.request.urlopen(taban + "/stages"))
    ozet = []
    for st in asamalar[:40]:
        try:
            q = json.load(urllib.request.urlopen(
                f"{taban}/stages/{st['stageId']}/{st['attemptId']}/taskSummary?quantiles=0.0,0.25,0.5,0.75,1.0"))
            ozet.append({"stageId": st["stageId"], "ad": st["name"][:60], "gorev": st["numTasks"],
                         "sure_ms_ceyrekler": q.get("executorRunTime"),
                         "shuffle_okuma_bayt": st.get("shuffleReadBytes"), "shuffle_yazma_bayt": st.get("shuffleWriteBytes")})
        except Exception:
            pass
    with open(os.path.join(KANIT, "spark-ui-asamalar.json"), "w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False, indent=1)
    print("  📝 kanit/spark-ui-asamalar.json")
except Exception as e:
    print("Spark UI REST okunamadı:", e)

if a.ui_bekle:
    print(f"SPARK_UI_HAZIR — {a.ui_bekle} s açık: http://localhost:4040", flush=True)
    time.sleep(a.ui_bekle)
spark.stop()
