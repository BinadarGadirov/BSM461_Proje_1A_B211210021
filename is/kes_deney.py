# -*- coding: utf-8 -*-
"""Atomik yazma deneyi — yazma işini YARIDA KESER (Ctrl+C ile aynı sinyal: SIGINT).

Spark kapsayıcısında düz Python ile çalışır (spark-submit ile değil):
  docker compose exec spark python3 is/kes_deney.py [--bekle 4]

Adımlar:
  1. Her iki hedefe de TAM bir yazma yapılır (yazma_surumu=1) ve okunur      → "once"
  2. Aynı hedeflere yazma_surumu=2 ile üzerine yazma başlatılır; "YAZMA_BASLADI" görüldükten
     --bekle saniye sonra işe SIGINT gönderilir (yazma yarıda kalır)
  3. İki hedef yeniden okunur                                                 → "sonra"
Delta: tablo hâlâ sürüm-1'in tam verisini göstermeli. Parquet: eski veri silinmiş, yeni veri yarım.
"""
import argparse, os, signal, subprocess, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("--bekle", type=float, default=4.0, help="YAZMA_BASLADI'dan kaç saniye sonra kesilsin")
a = ap.parse_args()
KOK = os.environ.get("BSM_KOK", "/kit")
SUBMIT = "/opt/spark/bin/spark-submit"
LOG = os.path.join(KOK, "kanit", "kirilma-deneyi-atomik.log")
os.makedirs(os.path.dirname(LOG), exist_ok=True)


def gunluk(s):
    print(s, flush=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(time.strftime("%H:%M:%S ") + s + "\n")


def calistir(*arg):
    gunluk("$ spark-submit " + " ".join(arg))
    r = subprocess.run([SUBMIT, *arg], cwd=KOK, capture_output=True, text=True)
    for satir in (r.stdout or "").splitlines():
        if any(k in satir for k in ("YAZMA", "DELTA", "PARQUET", "📏", "beklenen")):
            gunluk("   " + satir)
    if r.returncode:
        gunluk(f"   (çıkış kodu {r.returncode}) " + (r.stderr or "")[-400:])


def kesilen(hedef):
    gunluk(f"$ spark-submit is/yarim_yazma.py --hedef {hedef} --surum 2   → YAZMA_BASLADI + {a.bekle}s sonra SIGINT")
    p = subprocess.Popen([SUBMIT, "is/yarim_yazma.py", "--hedef", hedef, "--surum", "2"], cwd=KOK,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
    for satir in p.stdout:
        if "YAZMA_BASLADI" in satir:
            gunluk("   " + satir.strip())
            time.sleep(a.bekle)
            os.killpg(p.pid, signal.SIGINT)
            gunluk(f"   >>> SIGINT gönderildi ({a.bekle} s sonra) — Ctrl+C ile aynı")
            break
        if "YAZMA_BITTI" in satir:
            gunluk("   ⚠️ yazma kesilemeden bitti — --bekle değerini küçültün")
            break
    try:
        kalan, _ = p.communicate(timeout=120)
    except subprocess.TimeoutExpired:
        os.killpg(p.pid, signal.SIGKILL)
        kalan, _ = p.communicate()
    for satir in (kalan or "").splitlines():
        if any(k in satir for k in ("YAZMA_BITTI", "Exception", "Error", "aborted", "interrupt")):
            gunluk("   " + satir.strip()[:300])
    gunluk(f"   işin çıkış kodu: {p.returncode}")


gunluk("=" * 70 + "\nATOMİK YAZMA DENEYİ başladı")
calistir("is/yarim_yazma.py", "--hedef", "delta", "--surum", "1")
calistir("is/yarim_yazma.py", "--hedef", "parquet", "--surum", "1")
calistir("is/yarim_kontrol.py", "--etiket", "once")
kesilen("delta")
kesilen("parquet")
calistir("is/yarim_kontrol.py", "--etiket", "sonra")
gunluk("ATOMİK YAZMA DENEYİ bitti")
