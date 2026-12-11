# -*- coding: utf-8 -*-
"""Canlı pano (Z9) — Mağaza zinciri satış & stok · grup B211210021

Veri: MongoDB (servis deposu). Akış hattı stok_anlik / uyarilar / ciro_pencere koleksiyonlarını yazar;
toplu hat (servis_yukle.py) urunler / magazalar / kategoriler / gunluk koleksiyonlarını yazar.
Canlı sekme 10 saniyede bir kendini yeniler.   http://localhost:8501
"""
import os
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

MONGO = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")
KRITIK_ESIK = 25
MAVI, GRI, METIN = "#257de0", "#666666", "#191919"
SERI = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
GUNLER = ["Pzt", "Sal", "Çar", "Per", "Cum", "Cmt", "Paz"]

st.set_page_config(page_title="Satış & Stok Panosu · BSM 461", page_icon="📦", layout="wide")
st.markdown("""
<style>
  .block-container {padding-top: 1.4rem; padding-bottom: 2rem; max-width: 1400px;}
  .ust {display:flex; justify-content:space-between; align-items:flex-end; border-bottom:1px solid #e6e6e6;
        padding-bottom:.6rem; margin-bottom:1rem;}
  .ust h1 {font-size:1.55rem; margin:0; color:#191919; font-weight:700; letter-spacing:-.01em;}
  .ust .alt {color:#666; font-size:.85rem; margin-top:.15rem;}
  .rozet {display:inline-block; padding:.18rem .6rem; border-radius:999px; font-size:.75rem; font-weight:600;}
  .canli {background:#e6f4ea; color:#0a6b1f;} .bekle {background:#fff4e0; color:#8a5a00;}
  .kart {background:#fff; border:1px solid #ececec; border-radius:12px; padding:.9rem 1rem; height:100%;}
  .kart .etiket {color:#666; font-size:.78rem; text-transform:uppercase; letter-spacing:.04em;}
  .kart .deger {color:#191919; font-size:1.7rem; font-weight:700; margin-top:.15rem; line-height:1.1;}
  .kart .not {color:#888; font-size:.78rem; margin-top:.2rem;}
  .kart.uyari {border-color:#f5c2c2; background:#fff8f8;} .kart.uyari .deger {color:#c62828;}
  div[data-testid="stTabs"] button p {font-size:.95rem; font-weight:600;}
</style>""", unsafe_allow_html=True)


@st.cache_resource
def db():
    return MongoClient(MONGO, serverSelectionTimeoutMS=2000)["bsm461"]


def df(koleksiyon, sorgu=None, siralama=None, limit=0):
    try:
        imlec = db()[koleksiyon].find(sorgu or {})
        if siralama:
            imlec = imlec.sort(siralama)
        if limit:
            imlec = imlec.limit(limit)
        return pd.DataFrame(list(imlec))
    except Exception:
        return pd.DataFrame()


def kart(etiket, deger, not_="", uyari=False):
    st.markdown(f'<div class="kart{" uyari" if uyari else ""}"><div class="etiket">{etiket}</div>'
                f'<div class="deger">{deger}</div><div class="not">{not_}</div></div>', unsafe_allow_html=True)


def tl(x):
    if x >= 1e9: return f"{x/1e9:,.2f} mr ₺".replace(",", "X").replace(".", ",").replace("X", ".")
    if x >= 1e6: return f"{x/1e6:,.1f} mn ₺".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"{x:,.0f} ₺".replace(",", ".")


def sade(fig, yukseklik=320):
    fig.update_layout(height=yukseklik, margin=dict(l=10, r=10, t=36, b=10), plot_bgcolor="white",
                      paper_bgcolor="white", font=dict(color=METIN, size=12), legend_title_text="",
                      hoverlabel=dict(bgcolor="white"))
    fig.update_xaxes(showgrid=False, linecolor="#e6e6e6")
    fig.update_yaxes(gridcolor="#eeeeee", zeroline=False)
    return fig


try:
    db().command("ping"); bagli = True
except Exception:
    bagli = False

st.markdown(f"""<div class="ust"><div><h1>📦 Mağaza Zinciri · Satış & Stok Panosu</h1>
<div class="alt">BSM 461 Büyük Veriye Giriş · Grup B211210021 · Şablon 2 · Kafka → Spark Structured Streaming → MongoDB</div></div>
<div><span class="rozet {'canli' if bagli else 'bekle'}">{'● MongoDB bağlı' if bagli else '○ MongoDB bekleniyor'}</span></div></div>""",
            unsafe_allow_html=True)

sekme_canli, sekme_toplu, sekme_sistem = st.tabs(["⚡ Canlı akış", "📊 Toplu analiz (14 gün)", "🧭 Sistem"])


# ─────────────────────────────────────────────────────────────── CANLI
@st.fragment(run_every=10)
def canli():
    stok = df("stok_anlik")
    ciro = df("ciro_pencere", siralama=[("pencere_bas", -1)], limit=2000)
    uyarilar = df("uyarilar", siralama=[("uyari_zamani", -1)], limit=200)
    simdi = datetime.now(timezone.utc).replace(tzinfo=None)
    if stok.empty:
        st.info("Henüz akış verisi yok. Akış hattını başlatın:  `docker compose exec spark spark-submit is/akis_satis.py`")
        return
    kritik = stok[stok.kritik == True] if "kritik" in stok else stok.iloc[0:0]   # noqa: E712
    son = stok["guncellendi"].max() if "guncellendi" in stok else None
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        kart("Kritik stoktaki ürün", f"{len(kritik)}", f"eşik: stok < {KRITIK_ESIK} adet", uyari=len(kritik) > 0)
    with c2:
        if not ciro.empty:
            son_p = ciro.pencere_bas.max()
            kart("Son 5 dk pencere cirosu", tl(ciro[ciro.pencere_bas == son_p].ciro.sum()),
                 f"pencere {pd.Timestamp(son_p):%H:%M} UTC · {ciro[ciro.pencere_bas == son_p].magaza_id.nunique()} mağaza")
        else:
            kart("Son 5 dk pencere cirosu", "—")
    with c3:
        kart("Akışta işlenen olay", f"{int(stok.olay_sayisi.sum()):,}".replace(",", "."), f"{len(stok)} farklı ürün")
    with c4:
        if son is not None and pd.notna(son):
            gec = (simdi - pd.Timestamp(son).to_pydatetime().replace(tzinfo=None)).total_seconds()
            kart("Son güncelleme", f"{gec:.0f} sn önce", "uyarı süresi şartı ≤ 120 sn", uyari=gec > 120)
        else:
            kart("Son güncelleme", "—")
    st.write("")
    sol, sag = st.columns([3, 2])
    with sol:
        if not ciro.empty:
            c = ciro.groupby(["pencere_bas", "magaza_id"], as_index=False).ciro.sum()
            ust = c.groupby("magaza_id").ciro.sum().nlargest(5).index
            c["mağaza"] = c.magaza_id.apply(lambda m: f"Mağaza {m}" if m in ust else "Diğer 15 mağaza")
            c = c.groupby(["pencere_bas", "mağaza"], as_index=False).ciro.sum()
            sira = [f"Mağaza {m}" for m in ust] + ["Diğer 15 mağaza"]
            fig = px.bar(c, x="pencere_bas", y="ciro", color="mağaza", category_orders={"mağaza": sira},
                         color_discrete_sequence=SERI[:5] + ["#bdbdbd"],
                         title="Mağaza başına 5 dakikalık ciro (en yüksek 5 mağaza)",
                         labels={"pencere_bas": "pencere başlangıcı (UTC)", "ciro": "net ciro (₺)"})
            fig.update_traces(marker_line_color="white", marker_line_width=1)
            st.plotly_chart(sade(fig, 360), use_container_width=True)
    with sag:
        st.markdown("**Kritik stoktaki ürünler**")
        if len(kritik):
            urun = df("urunler")
            t = kritik[["_id", "stok", "olay_sayisi"]].rename(columns={"_id": "ürün", "olay_sayisi": "olay"})
            if not urun.empty:
                t = t.merge(urun[["_id", "kategori"]].rename(columns={"_id": "ürün"}), on="ürün", how="left")
            st.dataframe(t.sort_values("stok").head(15), hide_index=True, use_container_width=True, height=330,
                         column_config={"stok": st.column_config.ProgressColumn(
                             "stok", min_value=int(min(0, t.stok.min())), max_value=KRITIK_ESIK, format="%d")})
        else:
            st.success("Kritik eşiğin altında ürün yok.")
    if not uyarilar.empty:
        with st.expander(f"Son uyarılar ({len(uyarilar)})"):
            st.dataframe(uyarilar[["urun_id", "stok", "olay_zamani", "uyari_zamani"]], hide_index=True,
                         use_container_width=True)


with sekme_canli:
    canli()

# ─────────────────────────────────────────────────────────────── TOPLU
with sekme_toplu:
    urun, mag, kat, gun = df("urunler"), df("magazalar"), df("kategoriler"), df("gunluk")
    if urun.empty:
        st.info("Toplu sonuçlar henüz yüklenmedi:  `docker compose exec spark spark-submit is/servis_yukle.py`")
    else:
        c1, c2, c3, c4 = st.columns(4)
        with c1: kart("14 günlük net ciro", tl(urun.net_ciro.sum()))
        with c2: kart("Satılan ürün adedi", f"{int(urun.satis_adet.sum()):,}".replace(",", "."))
        with c3: kart("Genel iade oranı", f"%{100*urun.iade_adet.sum()/urun.satis_adet.sum():.2f}")
        with c4:
            e = mag.sort_values("m2_basina_ciro", ascending=False).iloc[0]
            kart("m² başına en verimli", f"Mağaza {int(e._id)}", f"{e.sehir} · {tl(e.m2_basina_ciro)}/m²")
        st.write("")
        sol, sag = st.columns(2)
        with sol:
            u = urun.sort_values("net_ciro", ascending=False).head(15).iloc[::-1]
            u["ad"] = "ürün " + u._id.astype(str)
            fig = px.bar(u, x="net_ciro", y="ad", color="kategori", orientation="h",
                         category_orders={"kategori": sorted(urun.kategori.unique())},
                         color_discrete_sequence=SERI, title="T1 · En çok net ciro getiren 15 ürün",
                         labels={"net_ciro": "net ciro (₺)", "ad": ""})
            fig.update_yaxes(categoryorder="array", categoryarray=list(u.ad))
            st.plotly_chart(sade(fig, 420), use_container_width=True)
        with sag:
            k = kat.sort_values("iade_orani")
            fig = go.Figure(go.Bar(x=100 * k.iade_orani, y=k._id, orientation="h", marker_color=MAVI,
                                   text=[f"%{100*v:.2f}" for v in k.iade_orani], textposition="outside",
                                   cliponaxis=False))
            fig.update_layout(title="T1 · Kategori başına iade oranı (%)")
            fig.update_xaxes(range=[0, 100 * k.iade_orani.max() * 1.18])
            st.plotly_chart(sade(fig, 420), use_container_width=True)
        rows = [dict(magaza=int(m["_id"]), **d) for _, m in mag.iterrows() for d in m["desen"]]
        des = pd.DataFrame(rows)
        isi = des.groupby(["gun_no", "saat_tr"]).ciro.sum().unstack(fill_value=0)
        fig = go.Figure(go.Heatmap(z=isi.values, x=[f"{s:02d}:00" for s in isi.columns],
                                   y=[GUNLER[i - 1] for i in isi.index],
                                   colorscale=[[0, "#f3f8fe"], [0.3, "#9dc8f7"], [0.6, "#338ced"], [1, "#0e3d7e"]],
                                   hovertemplate="%{y} %{x}<br>%{z:,.0f} ₺<extra></extra>"))
        fig.update_layout(title="T2 · Haftanın günü × saat — net ciro")
        fig.update_yaxes(autorange="reversed")
        st.plotly_chart(sade(fig, 330), use_container_width=True)
        m = mag.sort_values("m2_basina_ciro", ascending=False)
        fig = go.Figure(go.Bar(x=[f"{int(i)} · {s}" for i, s in zip(m._id, m.sehir)], y=m.m2_basina_ciro,
                               marker_color=MAVI, hovertemplate="%{x}<br>%{y:,.0f} ₺/m²<extra></extra>"))
        fig.update_layout(title="T2 · Mağaza başına m² verimliliği (₺/m²)")
        st.plotly_chart(sade(fig, 330), use_container_width=True)

# ─────────────────────────────────────────────────────────────── SİSTEM
with sekme_sistem:
    st.markdown("""
**Omurga** — Üretici (`uretici.py`, grup B211210021) → **Kafka 4.0** konu `satislar` (6 bölüm, anahtar `urun_id`, acks=all + idempotent)
→ **Spark 3.5 Structured Streaming** (stok: pencereisiz durum · ciro: 5 dk sabit pencere, watermark 150 s, tekrar ayıklama)
→ **Delta Lake** (S3 / SeaweedFS) + **MongoDB 7** → bu pano.
Toplu yol: S3 ham JSON → Spark toplu iş (temizlik, join, toplulaştırma) → Parquet + Delta → MongoDB.
""")
    yol = "/kit/kanit/olcumler.csv"
    if os.path.exists(yol):
        o = pd.read_csv(yol)
        secim = st.multiselect("Ölçüm adımı", sorted(o.adim.unique()), default=[])
        st.dataframe(o[o.adim.isin(secim)] if secim else o, hide_index=True, use_container_width=True, height=420)
    else:
        st.caption("kanit/olcumler.csv henüz yok.")
