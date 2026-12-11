# BSM 461 Büyük Veriye Giriş — Dönem Projesi · Şube 1A · Grup B211210021

**Şablon 2 — Gerçek zamanlı satış ve stok takibi.** Bir mağaza zincirinin satış, iade ve stok girişi olaylarını
uçtan uca işleyen büyük veri hattı: Kafka → Spark Structured Streaming → Delta Lake (S3) + MongoDB → canlı pano,
ve S3'teki geçmiş veri üzerinde Spark toplu hattı.

| Üye | Numara |
|---|---|
| Busenur Öğünşen | B211210021 |
| Kaan Yılmaz | B221210077 |
| Binadar Gadirov | B221210561 |

Grup kodu = en küçük numara = **B211210021** · senaryo kartı: [`kanit/senaryo.txt`](kanit/senaryo.txt)

```
[uretici.py] ─▶ [Kafka 4.0: satislar, 6 bölüm] ─▶ [Spark 3.5 Structured Streaming] ─▶ [Delta (S3) + MongoDB 7] ─▶ [Streamlit pano :8501]
     │                                               stok (durumlu) · ciro (5 dk pencere)        ▲
     └─▶ [S3 ham JSON, tarih=…/] ─▶ [Spark toplu iş: temizle → join → topla] ─▶ [Parquet + Delta] ─┘
```

## Sorularımız

| Tür | Soru | Nerede |
|---|---|---|
| Akış A1 (eşik) | Hangi ürünün stoku kritik eşiğin (25 adet) altına düştü? | `is/akis_satis.py` → sorgu `stok` |
| Akış A2 (eğilim) | Mağaza başına 5 dakikalık ciro ve sıralaması | `is/akis_satis.py` → sorgu `ciro` |
| Toplu T1 | En çok net ciro getiren / en çok iade edilen ürünler ve kategoriler | `is/toplu_is.py` |
| Toplu T2 | Mağaza cirosunun haftanın günü × saat deseni; m² başına verimlilik | `is/toplu_is.py` |

## Sıfırdan çalıştırma

Gereken: Docker Desktop (Docker'a en az 5 GB bellek; MongoDB + pano ile 6 GB önerilir), internet (ilk kurulumda imajlar ve Spark kütüphaneleri).

### A) Tek komutla — bütün ölçüm ve deneyler (≈ 75–100 dk)

Windows: depo klasöründe **`CALISTIR.bat`** dosyasına çift tıklayın, ya da PowerShell'de:

```powershell
powershell -ExecutionPolicy Bypass -File deneyler\calistir_hepsi.ps1
# yalnızca bazı adımlar:  ... -Adimlar akis,kirilma
```

macOS / Linux / WSL: `bash deneyler/calistir_hepsi.sh` (aynı adımlar).

Betik her şeyi sırayla yapar ve sonuçları `kanit/` altına yazar: ortam doğrulama → 3 milyon olaylık toplu veri →
toplu hat → depolama/bölümleme/performans ölçümleri → Delta deneyleri → akış hattı ve watermark deneyi →
yeniden başlatma → kırılma deneyleri → MongoDB → grafikler → pano.

### B) Adım adım (komutların hepsi depo kökünde)

```bash
# 1. Altyapı (kit + grubun eklentileri) ve doğrulama
docker compose --profile servis build
docker compose up -d
docker compose --profile servis up -d            # MongoDB + pano
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
docker compose exec araclar python araclar/senaryo.py --grup B211210021 --sablon satis

# 2. Toplu veri (aynı grup kodu → her seferinde aynı veri)
docker compose exec araclar python araclar/uretici.py --grup B211210021 --sablon satis --toplu 3000000 --gun 14

# 3. Toplu hat ve ölçümler
docker compose exec spark spark-submit is/toplu_is.py
docker compose exec spark spark-submit is/depolama_olcum.py      # Z2, Z4
docker compose exec spark spark-submit is/bolum_olcum.py         # Z3
docker compose exec spark spark-submit is/performans.py          # Z5 (Spark UI: http://localhost:4040)
docker compose exec spark spark-submit is/delta_deney.py         # Z7
docker compose exec spark python3 is/kes_deney.py --bekle 15     # Z7 atomik yazma (yarıda kesme)

# 4. Akış hattı (iki terminal)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic satislar
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic satislar --partitions 6 --replication-factor 1
docker compose exec spark spark-submit is/akis_satis.py --etiket canli                         # terminal 1
docker compose exec araclar python araclar/uretici.py --grup B211210021 --sablon satis --hiz 50  # terminal 2

# 5. Servis deposu, grafikler, pano
docker compose exec spark spark-submit is/servis_yukle.py
docker compose exec araclar python analiz/olcek_hesap.py      # Z1 hesap (kart + ölçülen olay boyutu)
docker compose exec araclar python analiz/akis_ozet.py        # akış günlüklerinden gecikme/ilerleme özeti
docker compose exec araclar python analiz/grafikler.py
#    pano: http://localhost:8501
```

Durdurmak: `docker compose --profile servis down` · bütün veriyi silmek: `docker compose --profile servis down -v`.

## Depo düzeni

```
├── README.md · CALISTIR.bat
├── docker-compose.yml        kitten türetildi — değişiklikler aşağıda
├── spark/Dockerfile          kit Spark imajı + pymongo, pandas
├── araclar/                  kit araçları (değiştirilmedi) + temizle_akis.py, metin_png.py; Dockerfile'a matplotlib/streamlit/plotly
├── is/
│   ├── ortak_is.py           yollar, şema, temizlik kuralı (toplu ve akış AYNI kural), ölçüm kaydı
│   ├── toplu_is.py           toplu hat: ham → kirli veri sayımı → temizle/karantina → join → Parquet → Delta → T1, T2
│   ├── depolama_olcum.py     Z2 JSON↔Parquet, kodekler · Z4 küçük dosya
│   ├── bolum_olcum.py        Z3 anahtar adayları, sıcak nokta, tuzlama, tekrarın etkisi
│   ├── performans.py         Z5 broadcast↔sort-merge, shuffle bölüm sayısı (3'er tekrar)
│   ├── delta_deney.py        Z7 sürümler, zaman yolculuğu, OPTIMIZE
│   ├── yarim_yazma.py · yarim_kontrol.py · kes_deney.py    atomik yazma deneyi
│   ├── akis_satis.py         akış hattı: stok (A1) + 5 dk ciro (A2), tekrar ayıklama, MERGE ile tam bir kez
│   ├── olc_akis.py           akış deneylerinin sayımı (beklenen ↔ çıktı)
│   └── servis_yukle.py       Z6 MongoDB veri modeli + p50/p99 gecikme
├── analiz/                   grafikler.py (Z10, kanit/grafik-*.png) · olcek_hesap.py (Z1) · akis_ozet.py · cikti/ küçük CSV'ler
├── pano/app.py               Streamlit canlı pano (Z9)
├── deneyler/                 calistir_hepsi.ps1 / .sh
└── kanit/                    ortam.png · senaryo.txt · olcumler.csv · explain-*.txt · spark-ui-*.png · delta-history.txt
                              · atomik-deney.txt · kirilma-deneyi-*.log · akis/*.jsonl · grafik-*.png · pano-*.png · log/
```

## Kitte yaptığımız değişiklikler

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | `spark` servisi `spark/Dockerfile`'dan derleniyor (kit imajı + `pymongo`, `pandas`); `TZ=UTC` | akış işi sonuçları doğrudan MongoDB'ye yazıyor; saat dilimi kayması olmasın |
| `docker-compose.yml` | `s3`: `-ip.bind=0.0.0.0` ve sağlık denetimine kapsayıcı IP'si yedeği | SeaweedFS 4.48 yalnızca kapsayıcı IP'sini dinlediği için Windows'ta `localhost` denetimi "unhealthy" kalıyordu |
| `docker-compose.yml` | `pano-app` servisi (`--profile servis`, port 8501) | Z9 panosu |
| `spark-defaults.conf` | `spark.driver.memory` 1g → 2g | 3 milyon satırı tarih bölümlü Delta'ya yazarken `OutOfMemoryError: Java heap space` aldık |
| `araclar/Dockerfile` | `matplotlib`, `streamlit`, `plotly` eklendi; imaj etiketi `:3` | grafikler ve pano |
| `araclar/` | `temizle_akis.py`, `metin_png.py` eklendi | deneyleri tekrarlanabilir kılmak, ortam kanıtı |
| `uretici.py`, diğer kit dosyaları | **değiştirilmedi** | — |

Ham veri depoya konmaz; `--grup B211210021` ile aynı veri yeniden üretilir.

## Ölçüm ortamı

Bütün ölçümler grubun bilgisayarında (Windows 11, Docker Desktop, `DESKTOP-D271KU0`) 10–11 Aralık 2026'da alındı;
ayrıntı `kanit/log/docker-version.txt`, `kanit/log/docker-compose-ps.txt`, `kanit/ortam.png`. Her sayı `kanit/olcumler.csv`'de
(aynı ölçüm birden çok kez varsa en sonuncusu geçerlidir; ilk denemeler bellek hatası nedeniyle yarıda kalmıştı).
