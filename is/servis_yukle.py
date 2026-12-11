# -*- coding: utf-8 -*-
"""Z6 — servis deposu (MongoDB): toplu sonuçları erişim desenine göre modelle, yükle, gecikmeyi ölç.

Veri modeli (raporda §9):
  urunler      {_id: urun_id, kategori, marka, net_ciro, satis_adet, iade_orani, ...}   ← ürün kartı, tek okuma
  magazalar    {_id: magaza_id, sehir, metrekare, net_ciro, m2_basina_ciro,
                desen: [{gun_no, saat_tr, ciro, islem} × ≈98]}                          ← GÖMÜLÜ haftalık desen
  kategoriler  {_id: kategori, ...}
  stok_anlik   {_id: urun_id, stok, kritik, ...}   ← akış hattı yazar (yoksa toplu stok_son ile doldurulur)
  ciro_pencere {_id: etiket|pencere|magaza, ...}   ← akış hattı yazar; sınırsız büyür → ayrı koleksiyon (referans)

Erişim desenleri ve ölçüm: her desen için N sorgu, p50/p95/p99 (ms) → kanit/olcumler.csv
  docker compose exec spark spark-submit is/servis_yukle.py
"""
import os, random, statistics, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak_is import *                                     # noqa
from pymongo import ASCENDING, DESCENDING, MongoClient

spark = spark_ac("servis-yukle")
db = MongoClient(MONGO, serverSelectionTimeoutMS=5000)["bsm461"]
db.command("ping")
A = "Z6-servis"


def pd_(ad):
    return tablo_oku(spark, ad).toPandas()


urun = pd_("urun_ozet")
db.urunler.drop()
db.urunler.insert_many([{"_id": int(r.urun_id), **{k: (v.item() if hasattr(v, "item") else v)
                         for k, v in r._asdict().items() if k not in ("Index", "urun_id")}}
                        for r in urun.itertuples()])
db.urunler.create_index([("net_ciro", DESCENDING)])
db.urunler.create_index([("kategori", ASCENDING), ("net_ciro", DESCENDING)])

mo, ms = pd_("magaza_ozet"), pd_("magaza_saat")
db.magazalar.drop()
belgeler = []
for r in mo.itertuples():
    desen = ms[ms.magaza_id == r.magaza_id].sort_values(["gun_no", "saat_tr"])
    belgeler.append({"_id": int(r.magaza_id), "sehir": r.sehir, "metrekare": int(r.metrekare),
                     "net_ciro": float(r.net_ciro), "m2_basina_ciro": float(r.m2_basina_ciro),
                     "iade_orani": float(r.iade_orani),
                     "desen": [{"gun_no": int(x.gun_no), "saat_tr": int(x.saat_tr), "ciro": float(x.ciro),
                                "islem": int(x.islem)} for x in desen.itertuples()]})
db.magazalar.insert_many(belgeler)
boyutlar = [len(str(b)) for b in belgeler]
olcum(A, "magaza_belgesi_ortalama_boyut", statistics.mean(boyutlar) / 1024, "KB",
      aciklama="gömülü desen dizisiyle · MongoDB belge sınırı 16 MB")

db.kategoriler.drop()
db.kategoriler.insert_many([{"_id": r.kategori, "net_ciro": float(r.net_ciro), "satis_adet": int(r.satis_adet),
                             "iade_orani": float(r.iade_orani)} for r in pd_("kategori_ozet").itertuples()])
db.gunluk.drop()
db.gunluk.insert_many([{"_id": str(r.tarih), "gun_no": int(r.gun_no), "net_ciro": float(r.net_ciro),
                        "olay": int(r.olay)} for r in pd_("gunluk").itertuples()])

if db.stok_anlik.count_documents({}) == 0:        # akış hattı henüz yazmadıysa toplu stokla doldur
    db.stok_anlik.insert_many([{"_id": int(r.urun_id), "stok": int(r.stok), "kritik": bool(r.stok < KRITIK_ESIK),
                                "kaynak": "toplu"} for r in pd_("stok_son").itertuples()])
db.stok_anlik.create_index("kritik")
olcum(A, "yuklenen_belge", f"urunler={db.urunler.count_documents({})} magazalar={db.magazalar.count_documents({})} "
      f"stok_anlik={db.stok_anlik.count_documents({})} ciro_pencere={db.ciro_pencere.count_documents({})}", "belge")


def gecikme(ad, fn, n, aciklama):
    random.seed(1)
    for _ in range(50):                      # ısınma
        fn()
    s = []
    for _ in range(n):
        t0 = time.perf_counter(); fn(); s.append((time.perf_counter() - t0) * 1000)
    s.sort()
    p = lambda q: s[min(len(s) - 1, int(q * len(s)))]
    olcum(A, f"{ad}_p50", p(0.50), "ms", n, aciklama)
    olcum(A, f"{ad}_p99", p(0.99), "ms", n, aciklama)
    return p(0.99)


gecikme("E1_urun_stok", lambda: db.stok_anlik.find_one({"_id": random.randint(1, 500)}), 2000,
        "find_one(_id=urun_id) — pano/mağaza terminali, en sık sorgu")
gecikme("E2_kritik_liste", lambda: list(db.stok_anlik.find({"kritik": True}, {"stok": 1})), 500,
        "find(kritik=true) — indeksli")
gecikme("E3_magaza_desen_gomulu", lambda: db.magazalar.find_one({"_id": random.randint(1, 20)}), 1000,
        "find_one(_id=magaza) — haftalık desen tek belgede")
gecikme("E4_en_cok_ciro_10", lambda: list(db.urunler.find({}, {"net_ciro": 1}).sort("net_ciro", -1).limit(10)), 500,
        "sort(net_ciro).limit(10) — indeksli")
db.urunler.drop_index("net_ciro_-1")
gecikme("E4_en_cok_ciro_10_indekssiz", lambda: list(db.urunler.find({}, {"net_ciro": 1}).sort("net_ciro", -1).limit(10)),
        500, "aynı sorgu, indeks kaldırıldı (karşılaştırma)")
db.urunler.create_index([("net_ciro", DESCENDING)])
if db.ciro_pencere.count_documents({}):
    db.ciro_pencere.create_index([("magaza_id", 1), ("pencere_bas", -1)])
    gecikme("E5_magaza_son_pencereler", lambda: list(db.ciro_pencere.find({"magaza_id": random.randint(1, 20)})
                                                     .sort("pencere_bas", -1).limit(12)), 1000,
            "akış çıktısı: mağazanın son 12 penceresi (1 saat)")
spark.stop()
