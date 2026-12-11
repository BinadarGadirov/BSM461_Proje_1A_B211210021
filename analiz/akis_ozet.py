# -*- coding: utf-8 -*-
"""Akış işinin ilerleme/gecikme günlüklerinden (kanit/akis/*.jsonl) özet ölçümler çıkarır → kanit/olcumler.csv

  · olaydan yazmaya gecikme (uyarı süresi şartı ≤ 120 s): p50 / en fazla — her deney için
  · yığın süresi, girdi hızı ↔ işleme hızı (tepe yük deneyi), watermark'ın attığı satır sayısı
  docker compose exec araclar python analiz/akis_ozet.py
"""
import csv, glob, json, os, socket, statistics
from datetime import datetime

KOK = os.environ.get("BSM_KOK", "/kit")
K = os.path.join(KOK, "kanit")
satirlar = []


def ekle(adim, ne, deger, birim, tekrar, aciklama):
    satirlar.append([datetime.now().isoformat(timespec="seconds"), adim, ne,
                     round(deger, 3) if isinstance(deger, float) else deger, birim, tekrar, aciklama,
                     socket.gethostname()])


def yuzdelik(x, q):
    x = sorted(x)
    return x[min(len(x) - 1, int(q * len(x)))]


for yol in sorted(glob.glob(os.path.join(K, "akis", "*-gecikme.jsonl"))):
    e = os.path.basename(yol).replace("-gecikme.jsonl", "")
    kayit = [json.loads(s) for s in open(yol, encoding="utf-8") if s.strip()]
    for sorgu in ("stok", "ciro"):
        g = [k["olaydan_yazmaya_s"] for k in kayit if k["sorgu"] == sorgu]
        if g:
            ekle("Z8-gecikme", f"{e}_{sorgu}_olaydan_yazmaya_p50", yuzdelik(g, 0.5), "s", len(g),
                 "yığındaki en yeni olay → Delta+Mongo yazımı bitti")
            ekle("Z8-gecikme", f"{e}_{sorgu}_olaydan_yazmaya_en_fazla", max(g), "s", len(g), "uyarı süresi şartı ≤ 120 s")

for yol in sorted(glob.glob(os.path.join(K, "akis", "*-ilerleme.jsonl"))):
    e = os.path.basename(yol).replace("-ilerleme.jsonl", "")
    kayit = [json.loads(s) for s in open(yol, encoding="utf-8") if s.strip()]
    for sorgu in ("stok", "ciro"):
        r = [k for k in kayit if k["sorgu"] == sorgu and k.get("girdi_satir")]
        if not r:
            continue
        sure = [k["sure_ms"].get("triggerExecution", 0) / 1000 for k in r]
        ekle("Z8-ilerleme", f"{e}_{sorgu}_yigin_suresi_ort", statistics.mean(sure), "s", len(r), "veri içeren yığınlar")
        ekle("Z8-ilerleme", f"{e}_{sorgu}_yigin_suresi_en_fazla", max(sure), "s", len(r), "tetik aralığı 15 s")
        ekle("Z8-ilerleme", f"{e}_{sorgu}_en_buyuk_yigin", max(k["girdi_satir"] for k in r), "satır", len(r), "")
        gh = [k["girdi_hiz"] or 0 for k in r]
        ih = [k["islem_hiz"] or 0 for k in r]
        ekle("Z8-ilerleme", f"{e}_{sorgu}_girdi_hizi_en_fazla", max(gh), "olay/s", len(r), "inputRowsPerSecond")
        ekle("Z8-ilerleme", f"{e}_{sorgu}_islem_hizi_en_fazla", max(ih), "olay/s", len(r), "processedRowsPerSecond")
        gec = sum(sum((d.get("gec_atilan") or 0) for d in k.get("durum", [])) for k in kayit if k["sorgu"] == sorgu)
        # numRowsDroppedByWatermark yığın başınadır (birikimli değil) → toplanır
        ekle("Z8-ilerleme", f"{e}_{sorgu}_watermark_atilan_satir", gec, "satır", len(r),
             "stateOperators.numRowsDroppedByWatermark toplamı")

if satirlar:
    yol = os.path.join(K, "olcumler.csv")
    with open(yol, "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(satirlar)
    for s in satirlar:
        print(" ", s[1], s[2], s[3], s[4])
print(f"✓ {len(satirlar)} özet ölçüm kanit/olcumler.csv'ye eklendi")
