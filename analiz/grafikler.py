# -*- coding: utf-8 -*-
"""Z10 — iki toplu sorumuzu cevaplayan grafikler (+ akış çıktısından bir grafik).

Girdi: toplu_is.py'nin küçültülmüş çıktıları (analiz/cikti/*.csv) · Çıktı: kanit/grafik-*.png
  docker compose exec araclar python analiz/grafikler.py
Her grafiğin bulgu cümlesi kanit/grafik-bulgular.txt dosyasına sayılarla birlikte yazılır.
"""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

KOK = os.environ.get("BSM_KOK", "/kit")
C = os.path.join(KOK, "analiz", "cikti")
K = os.path.join(KOK, "kanit")
os.makedirs(K, exist_ok=True)

# Renkler: doğrulanmış varsayılan palet (kategorik sıra sabit) · tek seri = mavi · büyüklük = tek renk tonu
SERI = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
METIN, IKINCIL, IZGARA = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": IZGARA,
                     "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL, "ytick.color": IKINCIL,
                     "axes.titlesize": 12, "axes.titleweight": "bold", "axes.titlecolor": METIN,
                     "axes.spines.top": False, "axes.spines.right": False})
GUNLER = ["Pzt", "Sal", "Çar", "Per", "Cum", "Cmt", "Paz"]
bulgular = []


def kaydet(fig, ad):
    fig.tight_layout()
    fig.savefig(os.path.join(K, ad), dpi=200)
    plt.close(fig)
    print("  ✓ kanit/" + ad)


def tl(x):
    return f"{x/1e6:,.0f} M".replace(",", ".")


# ── G1 (T1): en çok net ciro getiren 15 ürün, kategoriye göre renkli ───────────────────────
u = pd.read_csv(os.path.join(C, "urun_ozet.csv"))
kategoriler = sorted(u.kategori.unique())
renk = {k: SERI[i % 8] for i, k in enumerate(kategoriler)}
ust = u.sort_values("net_ciro", ascending=False).head(15).iloc[::-1]
fig, ax = plt.subplots(figsize=(8, 5.2))
ax.barh([f"ürün {i}" for i in ust.urun_id], ust.net_ciro / 1e6, color=[renk[k] for k in ust.kategori],
        height=0.7, edgecolor="white", linewidth=1)
ax.set_xlabel("net ciro (milyon TL, 14 gün)")
ax.set_title("T1 · En çok net ciro getiren 15 ürün")
ax.grid(axis="x", color=IZGARA, linewidth=0.8); ax.set_axisbelow(True)
for y, (v, k) in enumerate(zip(ust.net_ciro, ust.kategori)):
    ax.text(v / 1e6, y, f"  {tl(v)} · {k}", va="center", fontsize=8, color=IKINCIL)
ax.set_xlim(0, ust.net_ciro.max() / 1e6 * 1.35)
el = [plt.Rectangle((0, 0), 1, 1, color=renk[k]) for k in kategoriler]
ax.legend(el, kategoriler, loc="lower right", fontsize=8, frameon=False, ncol=2)
kaydet(fig, "grafik-1-urun-ciro.png")
pay = u.sort_values("net_ciro", ascending=False).head(5).net_ciro.sum() / u.net_ciro.sum()
olay_pay = u.olay_sayisi.max() / u.olay_sayisi.sum()
bulgular.append(f"G1: İlk 5 ürün toplam net cironun %{100*pay:.1f}'ini getiriyor; tek başına ürün "
                f"{int(u.loc[u.olay_sayisi.idxmax(),'urun_id'])} olayların %{100*olay_pay:.1f}'inde geçiyor "
                f"(çarpık dağılım — bölüm anahtarı kararını etkiler).")

# ── G2 (T1): kategori başına iade oranı ────────────────────────────────────────────────────
k = pd.read_csv(os.path.join(C, "kategori_ozet.csv")).sort_values("iade_orani")
ort_iade = k.iade_adet.sum() / k.satis_adet.sum()
fig, ax = plt.subplots(figsize=(8, 3.6))
ax.barh(k.kategori, 100 * k.iade_orani, color=SERI[0], height=0.65, edgecolor="white")
ax.axvline(100 * ort_iade, color=IKINCIL, linestyle="--", linewidth=1)
ax.text(100 * ort_iade, len(k) - 0.4, f" genel ort. %{100*ort_iade:.2f}", fontsize=8, color=IKINCIL)
for y, v in enumerate(k.iade_orani):
    ax.text(100 * v, y, f" %{100*v:.2f}", va="center", fontsize=8, color=METIN)
ax.set_xlabel("iade oranı (iade adedi ÷ satış adedi, %)")
ax.set_title("T1 · Kategori başına iade oranı")
ax.set_xlim(0, 100 * k.iade_orani.max() * 1.25)
ax.grid(axis="x", color=IZGARA); ax.set_axisbelow(True)
kaydet(fig, "grafik-2-iade-orani.png")
bulgular.append(f"G2: Kategoriler arasında iade oranı %{100*k.iade_orani.min():.2f}–%{100*k.iade_orani.max():.2f} "
                f"aralığında (genel %{100*ort_iade:.2f}); fark {100*(k.iade_orani.max()-k.iade_orani.min()):.2f} puan "
                f"— iade, kategoriden bağımsız görünüyor. Ürün düzeyinde aralık "
                f"%{100*u.iade_orani.min():.1f}–%{100*u.iade_orani.max():.1f} (az satışlı ürünlerde gürültü).")

# ── G3 (T2): haftanın günü × saat — ciro ısı haritası ─────────────────────────────────────
ms = pd.read_csv(os.path.join(C, "magaza_saat.csv"))
isi = ms.groupby(["gun_no", "saat_tr"]).ciro.sum().unstack(fill_value=0) / 1e6
fig, ax = plt.subplots(figsize=(8.5, 3.6))
from matplotlib.colors import LinearSegmentedColormap
mavi = LinearSegmentedColormap.from_list("mavi", ["#f3f8fe", "#9dc8f7", "#338ced", "#1757ac", "#0e3d7e"])
im = ax.imshow(isi.values, aspect="auto", cmap=mavi)
ax.set_yticks(range(len(isi.index)), [GUNLER[i - 1] for i in isi.index])
ax.set_xticks(range(len(isi.columns)), [f"{s:02d}" for s in isi.columns])
ax.set_xlabel("saat (Türkiye)")
ax.set_title("T2 · Haftanın günü × saat — toplam net ciro (milyon TL)")
cb = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02); cb.outline.set_visible(False)
for s in ax.spines.values():
    s.set_visible(False)
kaydet(fig, "grafik-3-gun-saat-isi.png")
gun = ms.groupby("gun_no").ciro.sum()
saat = ms.groupby("saat_tr").ciro.sum()
hafta_ici = gun.loc[1:4].mean()
bulgular.append(f"G3: Cumartesi cirosu Pzt–Per ortalamasının {gun.loc[6]/hafta_ici:.2f} katı, Pazar {gun.loc[7]/hafta_ici:.2f}, "
                f"Cuma {gun.loc[5]/hafta_ici:.2f} katı; günün en yoğun saati {int(saat.idxmax()):02d}:00 "
                f"(en sakin açık saatin {saat.max()/saat[saat>0].min():.1f} katı). Mağazalar 09–22 arası açık.")

# ── G4 (T2): mağaza başına m² verimliliği ─────────────────────────────────────────────────
mo = pd.read_csv(os.path.join(C, "magaza_ozet.csv")).sort_values("m2_basina_ciro", ascending=False)
fig, ax = plt.subplots(figsize=(8.5, 3.8))
ax.bar([f"{m}\n{s[:3]}" for m, s in zip(mo.magaza_id, mo.sehir)], mo.m2_basina_ciro / 1e3, color=SERI[0],
       width=0.7, edgecolor="white")
ax.set_ylabel("net ciro / m² (bin TL)")
ax.set_title("T2 · Mağaza başına m² verimliliği (14 gün)")
ax.tick_params(axis="x", labelsize=7)
ax.grid(axis="y", color=IZGARA); ax.set_axisbelow(True)
kaydet(fig, "grafik-4-magaza-m2.png")
en, son = mo.iloc[0], mo.iloc[-1]
buyuk = mo.sort_values("net_ciro", ascending=False).head(2)
bulgular.append(f"G4: Ciroda en büyük iki mağaza {int(buyuk.iloc[0].magaza_id)} ve {int(buyuk.iloc[1].magaza_id)} "
                f"(diğerlerinin yaklaşık {buyuk.net_ciro.mean()/mo.net_ciro.median():.1f} katı); ama m² başına en verimli "
                f"mağaza {int(en.magaza_id)} ({en.sehir}, {en.m2_basina_ciro/1e3:.0f} bin TL/m²), en düşük "
                f"{int(son.magaza_id)} ({son.sehir}, {son.m2_basina_ciro/1e3:.0f} bin TL/m²).")

# ── G5 (akış): 5 dk pencerelerde toplam ciro — akış hattının çıktısından ───────────────────
a = os.path.join(C, "akis_ciro_ana.csv")
if os.path.exists(a):
    d = pd.read_csv(a, parse_dates=["pencere_bas"])
    t = d.groupby("pencere_bas").agg(ciro=("ciro", "sum"), olay=("olay_sayisi", "sum")).reset_index()
    fig, ax = plt.subplots(figsize=(8, 3.2))
    ax.plot(t.pencere_bas, t.olay, color=SERI[0], linewidth=2, marker="o", markersize=4)
    ax.set_ylabel("olay / 5 dk pencere")
    ax.set_title("Akış · 5 dakikalık pencerelerde işlenen olay sayısı")
    ax.grid(axis="y", color=IZGARA); ax.set_axisbelow(True)
    fig.autofmt_xdate()
    kaydet(fig, "grafik-5-akis-pencere.png")
    bulgular.append(f"G5: Akış çıktısında {len(t)} pencere, pencere başına ortalama {t.olay.mean():.0f} olay.")

with open(os.path.join(K, "grafik-bulgular.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(bulgular) + "\n")
print("\n".join(bulgular))
