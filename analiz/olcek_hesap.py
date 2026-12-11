# -*- coding: utf-8 -*-
"""Z1 — zarf arkası ölçek hesabı. Girdiler: senaryo kartı (grup.py) + ölçtüğümüz olay boyutu ve Parquet oranı
(kanit/olcumler.csv). Çıktı: hesaplanan değerler olcumler.csv'ye "Z1-hesap" adımıyla (ölçüm değil, HESAP).

  docker compose exec araclar python analiz/olcek_hesap.py
"""
import csv, os, socket, sys
from datetime import datetime

KOK = os.environ.get("BSM_KOK", "/kit")
sys.path.insert(0, os.path.join(KOK, "araclar"))
from grup import senaryo                                    # noqa: E402

GRUP = "B211210021"
s = senaryo(GRUP, "satis")
yol = os.path.join(KOK, "kanit", "olcumler.csv")
o = {}
for r in csv.DictReader(open(yol, encoding="utf-8")):
    o[(r["adim"], r["olcum"])] = r["deger"]
bayt = float(o[("Z1-olcek", "olay_basina_ortalama_bayt")])
json_mb = float(o[("Z2-bicim", "boyut_json")])
oran = {k: float(o[("Z2-bicim", f"boyut_parquet_{k}")]) / json_mb for k in ("snappy", "zstd", "gzip")}

hiz, tepe, gun = s["hiz"], s["hiz"] * s["tepe_carpan"], s["saklama_gun"]
satir = []


def h(ne, deger, birim, aciklama):
    satir.append([datetime.now().isoformat(timespec="seconds"), "Z1-hesap", ne,
                  round(deger, 4) if isinstance(deger, float) else deger, birim, 1, aciklama, socket.gethostname()])
    print(f"  {ne:42s} {deger:>18,.2f} {birim:8s} {aciklama}")


h("ortalama_hiz", hiz, "olay/s", "senaryo kartı")
h("tepe_hiz", tepe, "olay/s", f"kart: tepe çarpanı {s['tepe_carpan']}")
h("gunluk_olay", hiz * 86400, "olay/gün", "ortalama hız × 86.400")
h("gunluk_ham_json", hiz * 86400 * bayt / 1e9, "GB/gün", f"× {bayt:.1f} bayt/olay (ölçüldü)")
h("saklanan_ham_json", hiz * 86400 * bayt * gun / 1e12, "TB", f"× {gun} gün saklama (kart)")
for k, r in oran.items():
    h(f"saklanan_parquet_{k}", hiz * 86400 * bayt * gun * r / 1e12, "TB", f"Parquet/JSON oranı {r:.3f} (ölçüldü)")
h("tepe_giris_bant", tepe * bayt / 1e6, "MB/s", "tepe hız × olay boyutu (sıkıştırmasız)")
h("ortalama_giris_bant", hiz * bayt / 1e6, "MB/s", "")
h("kafka_7gun_rf3", hiz * 86400 * 7 * bayt * 3 / 1e12, "TB", "Kafka'da 7 gün tutma, 3 kopya (üretim önerisi)")
for kat in (10, 100):
    h(f"x{kat}_tepe_giris_bant", kat * tepe * bayt / 1e6, "MB/s", f"verinin {kat} katı")
    h(f"x{kat}_saklanan_parquet_zstd", kat * hiz * 86400 * bayt * gun * oran["zstd"] / 1e12, "TB", f"verinin {kat} katı")
    h(f"x{kat}_gunluk_olay", kat * hiz * 86400 / 1e6, "milyon olay/gün", f"verinin {kat} katı")

with open(yol, "a", newline="", encoding="utf-8") as f:
    csv.writer(f).writerows(satir)
print(f"✓ {len(satir)} hesap satırı eklendi")
