# -*- coding: utf-8 -*-
"""Bir metin dosyasını (terminal çıktısı) PNG'ye çevirir — kanit/ortam.png için.
  docker compose exec araclar python araclar/metin_png.py kanit/ortam.txt kanit/ortam.png "başlık"
"""
import sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

kaynak, hedef = sys.argv[1], sys.argv[2]
baslik = sys.argv[3] if len(sys.argv) > 3 else ""
DEGIS = {"✅": "[OK]", "❌": "[HATA]", "➖": "[ - ]", "🎉": "***", "⚠️": "[!]", "ℹ️": "[i]"}


def sade(s):
    for k, v in DEGIS.items():
        s = s.replace(k, v)
    return s.rstrip("\n").replace("\t", "    ")[:150]


satirlar = [sade(s) for s in open(kaynak, encoding="utf-8", errors="replace")]
yuk = 0.6 + 0.19 * (len(satirlar) + 2)
fig = plt.figure(figsize=(12, yuk), facecolor="#1e1e1e")
fig.text(0.012, 1 - 0.25 / yuk, baslik, color="#9cdcfe", family="DejaVu Sans Mono", fontsize=10, va="top")
for i, s in enumerate(satirlar):
    renk = "#6ad37f" if "[OK]" in s or "***" in s else ("#f48771" if "[HATA]" in s else "#d4d4d4")
    fig.text(0.012, 1 - (0.5 + 0.19 * (i + 1)) / yuk, s, color=renk, family="DejaVu Sans Mono", fontsize=9, va="top")
fig.savefig(hedef, dpi=130, facecolor=fig.get_facecolor())
print("✓", hedef)
