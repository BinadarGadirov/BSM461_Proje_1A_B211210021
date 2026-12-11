#!/usr/bin/env bash
# BSM 461 — Grup B211210021 — bütün ölçüm ve deneyler (macOS / Linux / WSL). Windows: CALISTIR.bat
#   bash deneyler/calistir_hepsi.sh                  # hepsi
#   bash deneyler/calistir_hepsi.sh akis kirilma     # yalnızca bazı adımlar
# Adımlar: hazirlik veri toplu depolama bolum performans delta akis yeniden kirilma servis grafik pano
set -u
cd "$(dirname "$0")/.."
GRUP=B211210021
ADIMLAR=${*:-"hazirlik veri toplu depolama bolum performans delta akis yeniden kirilma servis grafik pano"}
mkdir -p kanit/log kanit/akis
ANA=kanit/log/00-calistir_hepsi.log
yaz() { echo "$(date +%H:%M:%S)  $*" | tee -a "$ANA"; }
var() { [[ " $ADIMLAR " == *" $1 "* ]]; }
spark() { yaz "  spark-submit $1  (kanit/log/$2.log)"; local t=$SECONDS
  docker compose exec -T spark sh -c "spark-submit $1 > /kit/kanit/log/$2.log 2>&1"; local k=$?
  yaz "  bitti: $((SECONDS-t)) s · çıkış kodu $k"; [ $k -ne 0 ] && tail -15 "kanit/log/$2.log" | tee -a "$ANA"; }
bekle() { local s=$((SECONDS+${3:-300})); while [ $SECONDS -lt $s ]; do grep -qE "$2" "$1" 2>/dev/null && return 0; sleep 3; done
  yaz "  ⚠ '$2' görülmedi ($1)"; return 1; }
saglikli() { for _ in $(seq 40); do [ "$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null)" = healthy ] && return 0; sleep 3; done; return 1; }
konu_kur() { docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$1" >>"$ANA" 2>&1
  for _ in $(seq 8); do sleep 3
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$1" \
      --partitions 6 --replication-factor 1 >>"$ANA" 2>&1 && { yaz "  konu $1: 6 bölüm"; return; }; done; }
akis_basla() { local e=$1 k=$2 ek=${3:-} lg=akis-$1${4:-}; rm -f kanit/log/$lg.log
  docker compose exec -d spark sh -c "spark-submit is/akis_satis.py --konu $k --etiket $e $ek > /kit/kanit/log/$lg.log 2>&1"
  yaz "  akış işi: --etiket $e $ek"; bekle kanit/log/$lg.log AKIS_HAZIR 300 && sleep 25; }
akis_durdur() { touch "kanit/akis/$1.dur"; bekle "kanit/log/akis-$1${2:-}.log" AKIS_BITTI 120 || docker compose exec -T spark pkill -f "etiket $1"
  rm -f "kanit/akis/$1.dur"; sleep 5; }
uretici() { local e=$1 k=$2 ek=$3 kip=${4:--T}
  yaz "  üretici: --konu $k $ek $kip"
  docker compose exec $kip araclar sh -c "python araclar/uretici.py --grup $GRUP --sablon satis --konu $k $ek > /kit/kanit/log/uretici-$e.log 2>&1"; }
gonderilen() { grep -oE "toplam [0-9.]+ olay" "kanit/log/uretici-$1.log" 2>/dev/null | tail -1 | grep -oE "[0-9.]+" | tr -d .; }
olc() { local g; g=$(gonderilen "$1"); spark "is/olc_akis.py --konu $2 --etiket $1 --adim ${3:-Z8-akis} ${g:+--gonderilen $g} ${4:+--aciklama '$4'}" "olc-$1"; }
akis_deney() { local e=$1 wm=$2 ek=$3 sure=${4:-150} adim=${5:-Z8-akis} k=satislar-$1
  yaz "── akış deneyi '$e': watermark=$wm · $ek"; konu_kur $k
  docker compose exec -T araclar python araclar/temizle_akis.py --etiket $e >>"$ANA" 2>&1; rm -f kanit/akis/$e-*.jsonl
  akis_basla $e $k "--watermark '$wm'"; uretici $e $k "--hiz 50 --sure $sure $ek"; sleep 50; akis_durdur $e
  olc $e $k $adim "watermark=$wm"; }
ekran() { local t; t=$(command -v google-chrome || command -v chromium || command -v chromium-browser || \
  ls "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" 2>/dev/null || ls "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge" 2>/dev/null)
  [ -z "$t" ] && { yaz "  ⚠ tarayıcı yok — $1 için ekran görüntüsünü elle alın"; return; }
  timeout 45 "$t" --headless=new --disable-gpu --hide-scrollbars --no-first-run --user-data-dir=/tmp/bsm461-tarayici \
    --window-size=${3:-1600},${4:-1100} --virtual-time-budget=15000 --screenshot="$PWD/$2" "$1" >/dev/null 2>&1
  [ -f "$2" ] && yaz "  📷 $2" || yaz "  ⚠ alınamadı: $1"; }

BAS=$SECONDS
yaz "════ BSM 461 · grup $GRUP · adımlar: $ADIMLAR ════"
docker info >/dev/null 2>&1 || { yaz "❌ Docker çalışmıyor"; exit 1; }
if var hazirlik; then yaz "── HAZIRLIK"
  docker compose --profile servis build >>"$ANA" 2>&1; docker compose up -d >>"$ANA" 2>&1
  docker compose --profile servis up -d mongo >>"$ANA" 2>&1; saglikli bsm461-kafka || { yaz "❌ Kafka sağlıklı değil"; exit 1; }
  { echo "\$ docker compose exec araclar python araclar/dogrula.py      ($(date '+%F %R'), $(hostname))"
    docker compose exec -T araclar python araclar/dogrula.py 2>&1; echo
    echo "\$ docker compose exec spark spark-submit is/dogrula_spark.py"
    docker compose exec -T spark sh -c "spark-submit is/dogrula_spark.py 2>&1 | grep -E 'Spark|Delta|Kafka|✅|🎉|Error|Exception'"; } > kanit/ortam.txt
  docker compose exec -T araclar python araclar/metin_png.py kanit/ortam.txt kanit/ortam.png "dogrula.py + dogrula_spark.py (terminal ciktisi)"
  docker compose exec -T araclar python araclar/senaryo.py --grup $GRUP --sablon satis > kanit/senaryo.txt
  docker compose ps > kanit/log/docker-compose-ps.txt; docker version > kanit/log/docker-version.txt 2>&1
  cat kanit/ortam.txt | tee -a "$ANA"; konu_kur satislar; fi
if var veri; then yaz "── VERİ"
  docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon satis --toplu 3000000 --gun 14 > kanit/log/uretici-toplu.log 2>&1
  tail -2 kanit/log/uretici-toplu.log | tee -a "$ANA"; fi
var toplu && { yaz "── TOPLU"; spark is/toplu_is.py toplu_is; }
var depolama && { yaz "── DEPOLAMA"; spark is/depolama_olcum.py depolama_olcum; }
var bolum && { yaz "── BÖLÜMLEME"; spark is/bolum_olcum.py bolum_olcum; }
if var performans; then yaz "── PERFORMANS + Spark UI"; rm -f kanit/log/performans.log
  docker compose exec -d spark sh -c "spark-submit is/performans.py --ui-bekle 90 > /kit/kanit/log/performans.log 2>&1"
  if bekle kanit/log/performans.log SPARK_UI_HAZIR 900; then
    ekran http://localhost:4040/jobs/ kanit/spark-ui-1-isler.png; ekran http://localhost:4040/stages/ kanit/spark-ui-2-asamalar.png
    uyg=$(curl -s localhost:4040/api/v1/applications | python3 -c "import sys,json;print(json.load(sys.stdin)[0]['id'])" 2>/dev/null)
    st=$(curl -s "localhost:4040/api/v1/applications/$uyg/stages" | python3 -c "import sys,json;s=[x for x in json.load(sys.stdin) if x['status']=='COMPLETE'];s.sort(key=lambda x:-x['numTasks']);print(s[0]['stageId'],s[0]['attemptId'])" 2>/dev/null)
    [ -n "$st" ] && ekran "http://localhost:4040/stages/stage/?id=${st% *}&attempt=${st#* }" kanit/spark-ui-3-gorev-dagilimi.png 1600 1800
    ekran http://localhost:4040/SQL/ kanit/spark-ui-4-sql.png; fi
  sleep 95; fi
if var delta; then yaz "── DELTA"; spark is/delta_deney.py delta_deney; rm -f kanit/atomik-deney.txt kanit/kirilma-deneyi-atomik.log
  docker compose exec -T spark sh -c "python3 is/kes_deney.py --bekle 15 > /kit/kanit/log/kes_deney.log 2>&1"; cat kanit/atomik-deney.txt | tee -a "$ANA"; fi
if var akis; then
  akis_deney ana "150 seconds" ""; akis_deney wm-gec03 "150 seconds" "--gec-orani 0.3"
  akis_deney wm30-kart "30 seconds" ""; akis_deney wm30-gec03 "30 seconds" "--gec-orani 0.3"; fi
if var yeniden; then for tur in yeniden yeniden-kontrol; do k=satislar-$tur; yaz "── YENİDEN BAŞLATMA '$tur'"; konu_kur $k
  docker compose exec -T araclar python araclar/temizle_akis.py --etiket $tur >>"$ANA" 2>&1
  akis_basla $tur $k; uretici $tur $k "--hiz 50 --sure 150" -d; sleep 60
  docker compose exec -T spark pkill -9 -f "etiket $tur"; yaz "  💥 akış işi öldürüldü (kill -9)"; sleep 20
  if [ $tur = yeniden ]; then akis_basla $tur $k "" -2; else akis_basla $tur $k "--checkpoint-ek yeni --baslangic latest" -2; fi
  bekle kanit/log/uretici-$tur.log toplam 300; sleep 50; akis_durdur $tur -2
  olc $tur $k Z8-yeniden "$([ $tur = yeniden ] && echo 'ayni checkpoint' || echo 'yeni checkpoint+latest')"; done; fi
if var kirilma; then
  e=kirilma-kafka; k=satislar-$e; kl=kanit/kirilma-deneyi-kafka.log; yaz "── KIRILMA 1: Kafka durdurulur"
  echo "KIRILMA DENEYİ — Kafka düğümü durdurulur ($(date))" > $kl; konu_kur $k
  docker compose exec -T araclar python araclar/temizle_akis.py --etiket $e >>"$ANA" 2>&1
  akis_basla $e $k; uretici $e $k "--hiz 50 --sure 150" -d; sleep 40
  echo "$(date +%T) docker compose stop kafka" >> $kl; docker compose stop kafka >>"$ANA" 2>&1; sleep 45
  echo "$(date +%T) docker compose start kafka" >> $kl; docker compose start kafka >>"$ANA" 2>&1; saglikli bsm461-kafka
  echo "$(date +%T) kafka sağlıklı: $?" >> $kl; bekle kanit/log/uretici-$e.log toplam 400; sleep 60; akis_durdur $e; olc $e $k Z11-kafka
  { echo; echo "── üretici günlüğü ──"; cat kanit/log/uretici-$e.log; echo; echo "── akış işi (uyarı/hata) ──"
    grep -E "WARN|ERROR|Exception|AKIS_|Timeout|disconnect" kanit/log/akis-$e.log | head -60; } >> $kl
  yaz "── KIRILMA 2: Delta yazarken S3 durdurulur"; rm -f kanit/log/kirilma-s3.log
  docker compose exec -d spark sh -c "spark-submit is/yarim_yazma.py --hedef delta --surum 3 > /kit/kanit/log/kirilma-s3.log 2>&1"
  if bekle kanit/log/kirilma-s3.log YAZMA_BASLADI 300; then sleep 3; docker compose stop s3 >>"$ANA" 2>&1; sleep 40
    docker compose start s3 >>"$ANA" 2>&1; saglikli bsm461-s3; sleep 60; fi
  cp kanit/log/kirilma-s3.log kanit/kirilma-deneyi-s3.log; spark "is/yarim_kontrol.py --etiket s3-kesintisi-sonrasi --adim Z11-s3" kirilma-s3-kontrol
  yaz "── KIRILMA 3: tepe yük"; e=tepe; k=satislar-$e; konu_kur $k
  docker compose exec -T araclar python araclar/temizle_akis.py --etiket $e >>"$ANA" 2>&1; rm -f kanit/akis/$e-*.jsonl
  akis_basla $e $k; uretici $e-400 $k "--hiz 400 --sure 90"; uretici $e-3000 $k "--hiz 3000 --sure 90"; sleep 60; akis_durdur $e
  spark "is/olc_akis.py --konu $k --etiket $e --adim Z11-tepe" olc-$e
  yaz "── KIRILMA 4: geç veri kartın dışına çıkarsa"; akis_deney gec10dk "150 seconds" "--gec-orani 0.5 --gec-en-fazla-dk 10" 150 Z11-gec; fi
var servis && { yaz "── SERVİS"; spark is/servis_yukle.py servis_yukle; }
var grafik && { yaz "── GRAFİKLER"; docker compose exec -T araclar python analiz/olcek_hesap.py > kanit/log/olcek_hesap.log 2>&1; docker compose exec -T araclar python analiz/akis_ozet.py > kanit/log/akis_ozet.log 2>&1; docker compose exec -T araclar python analiz/grafikler.py 2>&1 | tee kanit/log/grafikler.log; }
if var pano; then yaz "── PANO http://localhost:8501"; docker compose --profile servis up -d pano-app >>"$ANA" 2>&1; sleep 25
  ekran http://localhost:8501/ kanit/pano-1.png 1500 1400; fi
cp kanit/olcumler.csv kanit/log/olcumler-yedek.csv 2>/dev/null
yaz "════ BİTTİ · $(( (SECONDS-BAS)/60 )) dk ════"
