# -*- coding: utf-8 -*-
"""Bir akış deneyinin eski çıktısını ve checkpoint'ini S3'ten siler (deney yeniden çalıştırılabilsin diye).
  docker compose exec araclar python araclar/temizle_akis.py --etiket ana
"""
import argparse, sys
sys.path.insert(0, "/kit/araclar")
from ortak import s3

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True)
a = ap.parse_args()
c = s3()
for kova, onek in [("tablolar", f"satis/akis/{a.etiket}/"), ("islenmis", f"_checkpoint/satis/{a.etiket}")]:
    anahtarlar = [o["Key"] for sf in c.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek)
                  for o in sf.get("Contents", [])]
    for i in range(0, len(anahtarlar), 1000):
        c.delete_objects(Bucket=kova, Delete={"Objects": [{"Key": k} for k in anahtarlar[i:i + 1000]]})
    print(f"s3://{kova}/{onek}*  → {len(anahtarlar)} nesne silindi")
