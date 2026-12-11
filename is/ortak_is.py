# -*- coding: utf-8 -*-
"""Bütün Spark işlerimizin ortak parçaları: yollar, şema, temizlik kuralları, ölçüm kaydı.

Grup B211210021 · Şablon 2 (satış/stok) · BSM 461 dönem projesi.
Kapsayıcıda /kit altında çalışır. (BSM_YEREL=1 yalnızca kod denemesi içindir: S3/Delta yerine yerel Parquet.)
"""
import csv, os, socket, statistics, time
from datetime import datetime

from pyspark.sql import SparkSession, functions as F, types as T

GRUP = "B211210021"
SABLON = "satis"
YEREL = os.environ.get("BSM_YEREL") == "1"
KOK = os.environ.get("BSM_KOK", "/kit")
KANIT = os.path.join(KOK, "kanit")
ANALIZ_CIKTI = os.path.join(KOK, "analiz", "cikti")
S3 = os.environ.get("BSM_S3", "file:///home/claude/yerel/s3/") if YEREL else "s3a://"

HAM = f"{S3}ham/{SABLON}/"
BOYUT = f"{S3}ham/boyut/{SABLON}/"
BASLANGIC_STOK = f"{S3}ham/satis_baslangic_stok.csv"
PARQUET = f"{S3}islenmis/{SABLON}/"
TABLOLAR = f"{S3}tablolar/{SABLON}/"           # Delta tabloları: tablolar/satis/<ad>

KAFKA = os.environ.get("KAFKA", "kafka:29092")
MONGO = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")
KRITIK_ESIK = 25          # adet — ürün stoku bunun altına inerse uyarı (gerekçe: raporda §8)

# Ham olayın şeması — elle veriyoruz: şema çıkarımı bütün JSON'u bir kez fazladan okur (Z2 ölçümü).
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("siparis_id", T.StringType()),
    T.StructField("magaza_id", T.IntegerType()),
    T.StructField("urun_id", T.IntegerType()),
    T.StructField("adet", T.IntegerType()),
    T.StructField("birim_fiyat", T.DoubleType()),
    T.StructField("tur", T.StringType()),
])
SEMA_DDL = ("olay_zamani STRING, siparis_id STRING, magaza_id INT, urun_id INT, adet INT, "
            "birim_fiyat DOUBLE, tur STRING")
ALANLAR = [f.name for f in SEMA.fields]
ZORUNLU = ["olay_zamani", "siparis_id", "magaza_id", "urun_id", "adet", "tur"]   # birim_fiyat düzeltilebilir
TURLER = ["satis", "iade", "stok_girisi"]


def spark_ac(ad, **ayar):
    b = SparkSession.builder.appName(ad).config("spark.sql.session.timeZone", "UTC")
    if YEREL:
        b = b.master("local[2]").config("spark.sql.shuffle.partitions", "8").config("spark.ui.showConsoleProgress", "false")
    for k, v in ayar.items():
        b = b.config(k.replace("__", "."), v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


# ─────────────────────────────────────────────── tablo biçimi (Delta; yerel denemede Parquet)
def tablo_yolu(ad):
    return TABLOLAR + ad


def tablo_yaz(df, ad, mod="overwrite", bolum=None, **secenek):
    w = df.write.mode(mod)
    for k, v in secenek.items():
        w = w.option(k, v)
    if bolum:
        w = w.partitionBy(bolum)
    if YEREL:
        w.parquet(tablo_yolu(ad))
    else:
        w.format("delta").save(tablo_yolu(ad))


def tablo_oku(spark, ad, surum=None):
    if YEREL:
        return spark.read.parquet(tablo_yolu(ad))
    r = spark.read.format("delta")
    if surum is not None:
        r = r.option("versionAsOf", surum)
    return r.load(tablo_yolu(ad))


# ─────────────────────────────────────────────── temizlik kuralları (toplu ve akış AYNI kuralı kullanır)
def gecerli_kosul():
    """Zorunlu alanların hepsi dolu, tür bilinen, adet pozitif, zaman çözülebiliyor."""
    k = F.lit(True)
    for a in ZORUNLU:
        k = k & F.col(a).isNotNull()
    k = k & F.col("tur").isin(TURLER) & (F.col("adet") > 0) & F.col("zaman").isNotNull()
    return F.coalesce(k, F.lit(False))             # NULL karşılaştırma → geçersiz say


def zaman_ekle(df):
    """olay_zamani (ISO-8601, UTC 'Z') → zaman (timestamp). Spark oturum saat dilimi UTC."""
    return df.withColumn("zaman", F.to_timestamp("olay_zamani"))


def stok_degisimi():
    return (F.when(F.col("tur") == "satis", -F.col("adet"))
             .when(F.col("tur") == "iade", F.col("adet"))
             .otherwise(F.col("adet")))            # stok_girisi


def ciro():
    """Net ciro: satış artı, iade eksi, stok girişi ciroya girmez."""
    return (F.when(F.col("tur") == "satis", F.col("adet") * F.col("birim_fiyat"))
             .when(F.col("tur") == "iade", -F.col("adet") * F.col("birim_fiyat"))
             .otherwise(F.lit(0.0)))


# ─────────────────────────────────────────────── ölçüm kaydı: kanit/olcumler.csv
def olcum(adim, ne, deger, birim, tekrar=1, aciklama=""):
    os.makedirs(KANIT, exist_ok=True)
    yol = os.path.join(KANIT, "olcumler.csv")
    yeni = not os.path.exists(yol)
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "adim", "olcum", "deger", "birim", "tekrar", "aciklama", "makine"])
        if isinstance(deger, float):
            deger = round(deger, 4)
        w.writerow([datetime.now().isoformat(timespec="seconds"), adim, ne, deger, birim, tekrar, aciklama,
                    socket.gethostname()])
    print(f"  📏 [{adim}] {ne} = {deger} {birim}" + (f"  ({aciklama})" if aciklama else ""))


def sure_olc(fn, tekrar=3, isinma=True):
    """fn'i önce bir kez ısınma için, sonra `tekrar` kez çalıştırır; süreler (s) listesini döndürür."""
    if isinma:
        fn()
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fn()
        sureler.append(time.perf_counter() - t0)
    return sureler


def ort(x):
    return statistics.mean(x)


# ─────────────────────────────────────────────── dosya sistemi (S3 ya da yerel) üzerinde sayım
def dosya_say(spark, yol, uzanti=None):
    """yol altındaki (özyinelemeli) dosya sayısı ve toplam bayt. _delta_log ve gizli dosyalar hariç."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(conf)
    if not fs.exists(p):
        return 0, 0
    onek = fs.makeQualified(p).toString().rstrip("/")
    it = fs.listFiles(p, True)
    n = boyut = 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().toString()
        parca = ad[len(onek):] if ad.startswith(onek) else ad
        if "/_" in "/" + parca or "/." in "/" + parca:
            continue
        if uzanti and not ad.endswith(uzanti):
            continue
        n += 1
        boyut += f.getLen()
    return n, boyut


def listeleme_suresi(spark, yol):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(conf)
    t0 = time.perf_counter()
    it = fs.listFiles(p, True)
    n = 0
    while it.hasNext():
        it.next(); n += 1
    return time.perf_counter() - t0, n


def plan_kaydet(df, dosya, baslik=""):
    """explain(mode='formatted') çıktısını kanit/ altına yazar (PySpark explain yalnızca ekrana basar)."""
    plan = df._jdf.queryExecution().explainString(
        df.sparkSession._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
    os.makedirs(KANIT, exist_ok=True)
    with open(os.path.join(KANIT, dosya), "w", encoding="utf-8") as f:
        if baslik:
            f.write(f"# {baslik}\n\n")
        f.write(plan)
    print(f"  📝 plan → kanit/{dosya}")
    return plan
