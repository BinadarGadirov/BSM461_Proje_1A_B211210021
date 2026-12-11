# BSM 461 — Grup B211210021 — Bütün ölçüm ve deneyleri sırayla çalıştırır (Windows PowerShell).
#
#   Depo kökünde (docker-compose.yml'nin olduğu yerde) PowerShell açın ve:
#     powershell -ExecutionPolicy Bypass -File deneyler\calistir_hepsi.ps1
#   Yalnızca bazı adımlar:   ... -File deneyler\calistir_hepsi.ps1 -Adimlar akis,kirilma
#   Adımlar: hazirlik, veri, toplu, depolama, bolum, performans, delta, akis, yeniden, kirilma, servis, grafik, pano
#
# Her adımın ayrıntılı çıktısı kanit\log\ altına, bütün sayılar kanit\olcumler.csv'ye yazılır.
# Toplam süre: ilk seferde imaj indirme dahil ≈ 75–100 dk. Bilgisayar uyku moduna GİRMEMELİ.
param([string[]]$Adimlar = @("hazirlik", "veri", "toplu", "depolama", "bolum", "performans", "delta",
                             "akis", "yeniden", "kirilma", "servis", "grafik", "pano"), [switch]$Bastan)
# Kaldığı yerden devam: biten adımlar kanit\log\tamamlanan.txt'ye yazılır; yeniden çalıştırınca atlanır.
# Hepsini baştan çalıştırmak için:  ... calistir_hepsi.ps1 -Bastan
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$GRUP = "B211210021"
$Kok = Split-Path -Parent $PSScriptRoot
Set-Location $Kok
$Log = Join-Path $Kok "kanit\log"
New-Item -ItemType Directory -Force -Path $Log, (Join-Path $Kok "kanit\akis") | Out-Null
$Ana = Join-Path $Log "00-calistir_hepsi.log"
if ($Adimlar.Count -eq 1 -and $Adimlar[0] -like "*,*") { $Adimlar = $Adimlar[0].Split(",") }

function Yaz([string]$m, [string]$renk = "Gray") {
    $s = "$(Get-Date -Format 'HH:mm:ss')  $m"
    Write-Host $s -ForegroundColor $renk
    [IO.File]::AppendAllText($Ana, $s + "`r`n", [Text.Encoding]::UTF8)
}
function DC([string]$argumanlar) {
    # docker compose — çıktı ana günlüğe; PowerShell stderr'i hata saymasın diye cmd üzerinden
    $c = cmd /c "docker compose $argumanlar 2>&1"
    if ($c) { [IO.File]::AppendAllText($Ana, (($c | Out-String) -replace "`r?`n$", "") + "`r`n", [Text.Encoding]::UTF8) }
    return $LASTEXITCODE
}
function Spark([string]$betik, [string]$logad) {
    Yaz "  spark-submit $betik   (günlük: kanit\log\$logad.log)"
    $t = Get-Date
    DC "exec -T spark sh -c `"spark-submit $betik > /kit/kanit/log/$logad.log 2>&1`"" | Out-Null
    $k = $LASTEXITCODE
    Yaz ("  bitti: {0:N0} s · çıkış kodu {1}" -f ((Get-Date) - $t).TotalSeconds, $k) $(if ($k) { "Red" } else { "Green" })
    if ($k) { $script:AdimHata = $true; Get-Content (Join-Path $Log "$logad.log") -Tail 15 -ErrorAction SilentlyContinue | ForEach-Object { Yaz "    | $_" "DarkRed" } }
}
$script:AdimHata = $false
function Bitti([string]$adim) {
    if ($script:AdimHata) { Yaz "  ⚠ '$adim' adımında hata oldu — tamamlandı sayılmadı, yeniden çalıştırınca tekrarlanır" "Yellow" }
    else { [IO.File]::AppendAllText((Join-Path $Log "tamamlanan.txt"), "$adim`r`n", [Text.Encoding]::UTF8) }
    $script:AdimHata = $false
}
function Bekle-Satir([string]$dosya, [string]$desen, [int]$sn = 300) {
    $son = (Get-Date).AddSeconds($sn)
    while ((Get-Date) -lt $son) {
        if ((Test-Path $dosya) -and (Select-String -Path $dosya -Pattern $desen -Quiet -Encoding UTF8)) { return $true }
        Start-Sleep -Seconds 3
    }
    Yaz "  ⚠ '$desen' $sn s içinde görülmedi ($dosya)" "Yellow"; return $false
}
function Saglikli([string]$ad) {
    for ($i = 0; $i -lt 40; $i++) {
        $d = cmd /c "docker inspect -f {{.State.Health.Status}} $ad 2>&1"
        if ($d -eq "healthy") { return $true }
        Start-Sleep -Seconds 3
    }
    return $false
}
function Konu-Kur([string]$konu) {
    DC "exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $konu" | Out-Null
    for ($i = 0; $i -lt 8; $i++) {
        Start-Sleep -Seconds 3
        $k = DC "exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $konu --partitions 6 --replication-factor 1"
        if ($k -eq 0) { Yaz "  konu ${konu}: 6 bölüm, 1 kopya"; return }
    }
    Yaz "  ⚠ konu $konu oluşturulamadı" "Yellow"
}
function Akis-Basla([string]$etiket, [string]$konu, [string]$ek = "", [string]$logek = "") {
    $lg = "akis-$etiket$logek"
    Remove-Item (Join-Path $Log "$lg.log") -ErrorAction SilentlyContinue
    DC "exec -d spark sh -c `"spark-submit is/akis_satis.py --konu $konu --etiket $etiket $ek > /kit/kanit/log/$lg.log 2>&1`"" | Out-Null
    Yaz "  akış işi başlatıldı: --etiket $etiket $ek"
    if (Bekle-Satir (Join-Path $Log "$lg.log") "AKIS_HAZIR" 300) { Start-Sleep -Seconds 25 }
}
function Akis-Durdur([string]$etiket, [string]$logek = "") {
    New-Item -ItemType File -Force -Path (Join-Path $Kok "kanit\akis\$etiket.dur") | Out-Null
    if (-not (Bekle-Satir (Join-Path $Log "akis-$etiket$logek.log") "AKIS_BITTI" 120)) {
        DC "exec -T spark pkill -f `"etiket $etiket`"" | Out-Null
    }
    Remove-Item (Join-Path $Kok "kanit\akis\$etiket.dur") -ErrorAction SilentlyContinue
    Start-Sleep -Seconds 5
}
function Uretici([string]$etiket, [string]$konu, [string]$ek, [switch]$Arkaplan) {
    $lg = "uretici-$etiket"
    $kmt = "python araclar/uretici.py --grup $GRUP --sablon satis --konu $konu $ek > /kit/kanit/log/$lg.log 2>&1"
    Yaz "  üretici: --konu $konu $ek $(if ($Arkaplan) { '(arka planda)' })"
    if ($Arkaplan) { DC "exec -d araclar sh -c `"$kmt`"" | Out-Null } else { DC "exec -T araclar sh -c `"$kmt`"" | Out-Null }
}
function Gonderilen([string]$etiket) {
    $f = Join-Path $Log "uretici-$etiket.log"
    $m = Select-String -Path $f -Pattern "toplam ([\d\.]+) olay" -Encoding UTF8 | Select-Object -Last 1
    if ($m) { return ($m.Matches[0].Groups[1].Value -replace "\.", "") } else { return "" }
}
function Olc([string]$etiket, [string]$konu, [string]$adim = "Z8-akis", [string]$aciklama = "") {
    $g = Gonderilen $etiket
    $gArg = if ($g) { "--gonderilen $g" } else { "" }
    $aArg = if ($aciklama) { "--aciklama '$aciklama'" } else { "" }
    Spark "is/olc_akis.py --konu $konu --etiket $etiket --adim $adim $gArg $aArg" "olc-$etiket"
}
function Akis-Deney([string]$etiket, [string]$wm, [string]$ureticiEk, [int]$sure = 150, [string]$adim = "Z8-akis") {
    Yaz "── akış deneyi '$etiket': watermark=$wm · üretici $ureticiEk · $sure s × 50 olay/s" "Cyan"
    $konu = "satislar-$etiket"
    Konu-Kur $konu
    DC "exec -T araclar python araclar/temizle_akis.py --etiket $etiket" | Out-Null
    Remove-Item (Join-Path $Kok "kanit\akis\$etiket-*.jsonl") -ErrorAction SilentlyContinue
    Akis-Basla $etiket $konu "--watermark '$wm'"
    Uretici $etiket $konu "--hiz 50 --sure $sure $ureticiEk"
    Start-Sleep -Seconds 50                 # son yığınlar ve geç gelen olaylar işlensin (≥ 3 tetik)
    Akis-Durdur $etiket
    Olc $etiket $konu $adim "watermark=$wm"
}
function Ekran([string]$url, [string]$dosya, [int]$genislik = 1600, [int]$yukseklik = 1100) {
    $tarayici = @("${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe",
                  "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe",
                  "$env:ProgramFiles\Google\Chrome\Application\chrome.exe",
                  "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe") | Where-Object { Test-Path $_ } | Select-Object -First 1
    if (-not $tarayici) { Yaz "  ⚠ Edge/Chrome bulunamadı — $url için ekran görüntüsünü elle alın" "Yellow"; return }
    $hedef = Join-Path $Kok $dosya
    $profil = Join-Path $env:TEMP "bsm461-tarayici"
    Remove-Item $hedef -ErrorAction SilentlyContinue
    $p = Start-Process -FilePath $tarayici -PassThru -WindowStyle Hidden -ArgumentList @("--headless=new", "--disable-gpu",
        "--hide-scrollbars", "--no-first-run", "--user-data-dir=`"$profil`"", "--window-size=$genislik,$yukseklik",
        "--virtual-time-budget=15000", "--screenshot=`"$hedef`"", $url)
    for ($i = 0; $i -lt 45 -and -not (Test-Path $hedef); $i++) { Start-Sleep -Seconds 1 }
    Start-Sleep -Seconds 2
    if (-not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
    if (Test-Path $hedef) { Yaz "  📷 $dosya" "Green" } else { Yaz "  ⚠ ekran görüntüsü alınamadı: $url" "Yellow" }
}

$BAS = Get-Date
$TamamDosya = Join-Path $Log "tamamlanan.txt"
if ($Bastan) { Remove-Item $TamamDosya -ErrorAction SilentlyContinue }
elseif (-not $PSBoundParameters.ContainsKey("Adimlar") -and (Test-Path $TamamDosya)) {
    $bitmis = @(Get-Content $TamamDosya | ForEach-Object { $_.Trim() } | Where-Object { $_ })
    $Adimlar = @($Adimlar | Where-Object { $_ -eq "hazirlik" -or $bitmis -notcontains $_ })
    Yaz "↻ Kaldığı yerden devam — biten adımlar atlanıyor: $($bitmis -join ', ')" "Cyan"
}
Yaz "════ BSM 461 · grup $GRUP · adımlar: $($Adimlar -join ', ') ════" "Cyan"
cmd /c "docker info >nul 2>&1"
if ($LASTEXITCODE) { Yaz "❌ Docker çalışmıyor. Docker Desktop'ı açın, 'Engine running' olunca yeniden deneyin." "Red"; exit 1 }

if ($Adimlar -contains "hazirlik") {
    Yaz "── HAZIRLIK: imajlar (ilk seferde 10–20 dk), servisler, doğrulama" "Cyan"
    # İmajları tek tek, kopma olursa 6 kez yeniden deneyerek indir (yavaş/kesik bağlantıda build'in yarıda kalmaması için)
    foreach ($im in @("apache/spark:3.5.3-scala2.12-java17-python3-ubuntu", "apache/kafka:4.0.0", "chrislusf/seaweedfs:4.48",
                      "mongo:7.0", "python:3.12-slim")) {
        cmd /c "docker image inspect $im >nul 2>&1"
        $ok = ($LASTEXITCODE -eq 0)
        if ($ok) { Yaz "  ✓ $im zaten var" }
        for ($i = 1; $i -le 6 -and -not $ok; $i++) {
            Yaz "  docker pull $im  (deneme $i)"
            cmd /c "docker pull $im"          # ilerleme (MB) doğrudan bu pencerede görünür
            if ($LASTEXITCODE -eq 0) { $ok = $true } else { Start-Sleep -Seconds 15 }
        }
        if (-not $ok) { Yaz "❌ $im indirilemedi — internet bağlantısını kontrol edip CALISTIR.bat'ı yeniden çalıştırın" "Red"; exit 1 }
    }
    $k = 1
    for ($i = 1; $i -le 5 -and $k -ne 0; $i++) {
        Yaz "  imajlar derleniyor (deneme $i/5) — yavaş bağlantıda 10–20 dk sürebilir"
        # derleme adımları (--progress plain) bu pencerede canlı görünür, ayrıca günlüğe yazılır
        cmd /c "docker compose --progress plain --profile servis build 2>&1" | ForEach-Object {
            Write-Host $_
            [IO.File]::AppendAllText($Ana, "$_`r`n", [Text.Encoding]::UTF8)
        }
        $k = $LASTEXITCODE
    }
    if ($k -ne 0) { Yaz "❌ imaj derlenemedi (kanit\log\00-calistir_hepsi.log) — internet bağlantısını kontrol edip yeniden çalıştırın" "Red"; exit 1 }
    Yaz "  imajlar hazır" "Green"
    $k = DC "up -d"
    if ($k -ne 0) { Start-Sleep -Seconds 20; $k = DC "up -d" }          # ilk açılışta S3 yavaş kalkabilir
    DC "--profile servis up -d mongo" | Out-Null
    if (-not (Saglikli "bsm461-kafka")) { Yaz "❌ Kafka sağlıklı değil — 'docker compose logs kafka'" "Red"; exit 1 }
    if (-not (Saglikli "bsm461-s3")) { Yaz "❌ S3 sağlıklı değil — 'docker compose logs s3'" "Red"; exit 1 }
    if ($k -ne 0) { Yaz "❌ servisler açılamadı ('docker compose up -d' hata verdi) — kanit\log\00-calistir_hepsi.log" "Red"; exit 1 }
    Yaz "  servisler açık: kafka, s3, spark, araclar, mongo" "Green"
    $o = Join-Path $Kok "kanit\ortam.txt"
    "`$ docker compose exec araclar python araclar/dogrula.py      ($(Get-Date -Format 'yyyy-MM-dd HH:mm'), $env:COMPUTERNAME)" | Out-File $o -Encoding utf8
    cmd /c "docker compose exec -T araclar python araclar/dogrula.py >> `"$o`" 2>&1"
    "" | Out-File $o -Append -Encoding utf8
    "`$ docker compose exec spark spark-submit is/dogrula_spark.py" | Out-File $o -Append -Encoding utf8
    cmd /c "docker compose exec -T spark sh -c `"spark-submit is/dogrula_spark.py 2>&1 | grep -E 'Spark|Delta|Kafka|✅|🎉|Error|Exception'`" >> `"$o`" 2>&1"
    DC "exec -T araclar python araclar/metin_png.py kanit/ortam.txt kanit/ortam.png `"dogrula.py + dogrula_spark.py (terminal ciktisi)`"" | Out-Null
    cmd /c "docker compose exec -T araclar python araclar/senaryo.py --grup $GRUP --sablon satis > kanit\senaryo.txt 2>&1"
    cmd /c "docker compose ps > kanit\log\docker-compose-ps.txt 2>&1"
    cmd /c "docker version > kanit\log\docker-version.txt 2>&1"
    Get-Content $o | ForEach-Object { Yaz "    $_" }
    Konu-Kur "satislar"
}
if ($Adimlar -contains "hazirlik") { Bitti "hazirlik" }
if ($Adimlar -contains "veri") {
    Yaz "── VERİ: S3'e 3.000.000 olay, 14 gün (grup $GRUP)" "Cyan"
    $t = Get-Date
    cmd /c "docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon satis --toplu 3000000 --gun 14 > kanit\log\uretici-toplu.log 2>&1"
    Yaz ("  bitti: {0:N0} s" -f ((Get-Date) - $t).TotalSeconds) "Green"
    Get-Content (Join-Path $Log "uretici-toplu.log") -Tail 2 | ForEach-Object { Yaz "    $_" }
    if (-not (Select-String -Path (Join-Path $Log "uretici-toplu.log") -Pattern "toplam" -Quiet -Encoding UTF8)) { $script:AdimHata = $true }
}
if ($Adimlar -contains "veri") { Bitti "veri" }
if ($Adimlar -contains "toplu") { Yaz "── TOPLU HAT (Z5, Z10)" "Cyan"; Spark "is/toplu_is.py" "toplu_is" }
if ($Adimlar -contains "toplu") { Bitti "toplu" }
if ($Adimlar -contains "depolama") { Yaz "── DEPOLAMA ÖLÇÜMLERİ (Z2, Z4)" "Cyan"; Spark "is/depolama_olcum.py" "depolama_olcum" }
if ($Adimlar -contains "depolama") { Bitti "depolama" }
if ($Adimlar -contains "bolum") { Yaz "── BÖLÜMLEME (Z3)" "Cyan"; Spark "is/bolum_olcum.py" "bolum_olcum" }
if ($Adimlar -contains "bolum") { Bitti "bolum" }
if ($Adimlar -contains "performans") {
    Yaz "── PERFORMANS KARARI (Z5) + Spark UI ekran görüntüleri" "Cyan"
    $pl = Join-Path $Log "performans.log"
    Remove-Item $pl -ErrorAction SilentlyContinue
    DC "exec -d spark sh -c `"spark-submit is/performans.py --ui-bekle 90 > /kit/kanit/log/performans.log 2>&1`"" | Out-Null
    if (Bekle-Satir $pl "SPARK_UI_HAZIR" 900) {
        Ekran "http://localhost:4040/jobs/" "kanit\spark-ui-1-isler.png"
        Ekran "http://localhost:4040/stages/" "kanit\spark-ui-2-asamalar.png"
        try {
            $uyg = (Invoke-RestMethod "http://localhost:4040/api/v1/applications")[0].id
            $st = Invoke-RestMethod "http://localhost:4040/api/v1/applications/$uyg/stages" |
                  Where-Object { $_.status -eq "COMPLETE" } | Sort-Object numTasks -Descending | Select-Object -First 1
            Ekran "http://localhost:4040/stages/stage/?id=$($st.stageId)&attempt=$($st.attemptId)" "kanit\spark-ui-3-gorev-dagilimi.png" 1600 1800
        } catch { Yaz "  ⚠ Spark UI REST okunamadı: $_" "Yellow" }
        Ekran "http://localhost:4040/SQL/" "kanit\spark-ui-4-sql.png"
    }
    Bekle-Satir $pl "Stopped|SparkContext.*stop|B_hizlanma" 300 | Out-Null
    Start-Sleep -Seconds 95
}
if ($Adimlar -contains "performans") { Bitti "performans" }
if ($Adimlar -contains "delta") {
    Yaz "── DELTA (Z7): sürümler, zaman yolculuğu, OPTIMIZE · atomik yazma (yarıda kesme) deneyi" "Cyan"
    Spark "is/delta_deney.py" "delta_deney"
    Remove-Item (Join-Path $Kok "kanit\atomik-deney.txt"), (Join-Path $Kok "kanit\kirilma-deneyi-atomik.log") -ErrorAction SilentlyContinue
    Yaz "  python3 is/kes_deney.py --bekle 15  (günlük: kanit\kirilma-deneyi-atomik.log)"
    DC "exec -T spark sh -c `"python3 is/kes_deney.py --bekle 15 > /kit/kanit/log/kes_deney.log 2>&1`"" | Out-Null
    Get-Content (Join-Path $Kok "kanit\atomik-deney.txt") -ErrorAction SilentlyContinue | ForEach-Object { Yaz "    $_" }
}
if ($Adimlar -contains "delta") { Bitti "delta" }
if ($Adimlar -contains "akis") {
    Yaz "── AKIŞ HATTI (Z8): watermark deneyi — 4 koşu" "Cyan"
    Akis-Deney "ana"      "150 seconds" ""                    # senaryo kartı: geç oranı 0.15, en fazla 2 dk
    Akis-Deney "wm-gec03" "150 seconds" "--gec-orani 0.3"
    Akis-Deney "wm30-kart" "30 seconds" ""
    Akis-Deney "wm30-gec03" "30 seconds" "--gec-orani 0.3"
}
if ($Adimlar -contains "akis") { Bitti "akis" }
if ($Adimlar -contains "yeniden") {
    foreach ($tur in @("yeniden", "yeniden-kontrol")) {
        Yaz "── YENİDEN BAŞLATMA deneyi '$tur' (iş 60. sn'de -9 ile öldürülür)" "Cyan"
        $konu = "satislar-$tur"
        Konu-Kur $konu
        DC "exec -T araclar python araclar/temizle_akis.py --etiket $tur" | Out-Null
        Akis-Basla $tur $konu
        Uretici $tur $konu "--hiz 50 --sure 150" -Arkaplan
        Start-Sleep -Seconds 60
        DC "exec -T spark pkill -9 -f `"etiket $tur`"" | Out-Null
        Yaz "  💥 akış işi öldürüldü (kill -9) — çökme benzetimi" "Yellow"
        Start-Sleep -Seconds 20
        if ($tur -eq "yeniden") { Akis-Basla $tur $konu "" "-2" }
        else { Akis-Basla $tur $konu "--checkpoint-ek yeni --baslangic latest" "-2"; Yaz "  (kontrol: YENİ checkpoint + latest)" }
        Bekle-Satir (Join-Path $Log "uretici-$tur.log") "toplam" 300 | Out-Null
        Start-Sleep -Seconds 50
        Akis-Durdur $tur "-2"
        Olc $tur $konu "Z8-yeniden" $(if ($tur -eq "yeniden") { "ayni checkpoint" } else { "yeni checkpoint+latest" })
    }
}
if ($Adimlar -contains "yeniden") { Bitti "yeniden" }
if ($Adimlar -contains "kirilma") {
    Yaz "── KIRILMA 1 (Z11): akış sürerken Kafka durdurulur (45 s)" "Cyan"
    $e = "kirilma-kafka"; $konu = "satislar-$e"; $kl = Join-Path $Kok "kanit\kirilma-deneyi-kafka.log"
    "KIRILMA DENEYİ — Kafka düğümü durdurulur ($(Get-Date))" | Out-File $kl -Encoding utf8
    Konu-Kur $konu
    DC "exec -T araclar python araclar/temizle_akis.py --etiket $e" | Out-Null
    Akis-Basla $e $konu
    Uretici $e $konu "--hiz 50 --sure 150" -Arkaplan
    Start-Sleep -Seconds 40
    "$(Get-Date -Format HH:mm:ss) docker compose stop kafka" | Out-File $kl -Append -Encoding utf8
    DC "stop kafka" | Out-Null; Yaz "  💥 kafka durduruldu" "Yellow"
    Start-Sleep -Seconds 45
    "$(Get-Date -Format HH:mm:ss) docker compose start kafka" | Out-File $kl -Append -Encoding utf8
    DC "start kafka" | Out-Null
    $ok = Saglikli "bsm461-kafka"
    "$(Get-Date -Format HH:mm:ss) kafka sağlıklı: $ok" | Out-File $kl -Append -Encoding utf8
    Yaz "  kafka yeniden başladı (sağlıklı: $ok)"
    Bekle-Satir (Join-Path $Log "uretici-$e.log") "toplam" 400 | Out-Null
    Start-Sleep -Seconds 60
    Akis-Durdur $e
    Olc $e $konu "Z11-kafka"
    "`n── üretici günlüğü ──" | Out-File $kl -Append -Encoding utf8
    Get-Content (Join-Path $Log "uretici-$e.log") -Encoding UTF8 | Out-File $kl -Append -Encoding utf8
    "`n── akış işi günlüğü (uyarı/hata satırları) ──" | Out-File $kl -Append -Encoding utf8
    Select-String -Path (Join-Path $Log "akis-$e.log") -Pattern "WARN|ERROR|Exception|AKIS_|Timeout|disconnect" -Encoding UTF8 |
        Select-Object -First 60 | ForEach-Object { $_.Line } | Out-File $kl -Append -Encoding utf8

    Yaz "── KIRILMA 2 (Z11): Delta yazarken S3 durdurulur" "Cyan"
    $sl = Join-Path $Log "kirilma-s3.log"; Remove-Item $sl -ErrorAction SilentlyContinue
    DC "exec -d spark sh -c `"spark-submit is/yarim_yazma.py --hedef delta --surum 3 > /kit/kanit/log/kirilma-s3.log 2>&1`"" | Out-Null
    if (Bekle-Satir $sl "YAZMA_BASLADI" 300) {
        Start-Sleep -Seconds 3
        DC "stop s3" | Out-Null; Yaz "  💥 s3 durduruldu" "Yellow"
        Start-Sleep -Seconds 40
        DC "start s3" | Out-Null; Saglikli "bsm461-s3" | Out-Null; Yaz "  s3 yeniden başladı"
        Start-Sleep -Seconds 60
    }
    Copy-Item $sl (Join-Path $Kok "kanit\kirilma-deneyi-s3.log") -ErrorAction SilentlyContinue
    Spark "is/yarim_kontrol.py --etiket s3-kesintisi-sonrasi --adim Z11-s3" "kirilma-s3-kontrol"

    Yaz "── KIRILMA 3 (Z11): tepe yük — 8× (400 olay/s) ve zorlama (3000 olay/s)" "Cyan"
    $e = "tepe"; $konu = "satislar-$e"
    Konu-Kur $konu
    DC "exec -T araclar python araclar/temizle_akis.py --etiket $e" | Out-Null
    Remove-Item (Join-Path $Kok "kanit\akis\$e-*.jsonl") -ErrorAction SilentlyContinue
    Akis-Basla $e $konu
    Uretici "$e-400" $konu "--hiz 400 --sure 90"
    Uretici "$e-3000" $konu "--hiz 3000 --sure 90"
    Start-Sleep -Seconds 60
    Akis-Durdur $e
    Spark "is/olc_akis.py --konu $konu --etiket $e --adim Z11-tepe" "olc-$e"

    Yaz "── KIRILMA 4 (Z11): geç veri kartın dışına çıkarsa (yarısı geç, 10 dk'ya kadar)" "Cyan"
    Akis-Deney "gec10dk" "150 seconds" "--gec-orani 0.5 --gec-en-fazla-dk 10" 150 "Z11-gec"
}
if ($Adimlar -contains "kirilma") { Bitti "kirilma" }
if ($Adimlar -contains "servis") { Yaz "── SERVİS DEPOSU (Z6): MongoDB yükleme + gecikme ölçümü" "Cyan"; Spark "is/servis_yukle.py" "servis_yukle" }
if ($Adimlar -contains "servis") { Bitti "servis" }
if ($Adimlar -contains "grafik") {
    Yaz "── GRAFİKLER (Z10)" "Cyan"
    cmd /c "docker compose exec -T araclar python analiz/olcek_hesap.py > kanit\log\olcek_hesap.log 2>&1"
    cmd /c "docker compose exec -T araclar python analiz/akis_ozet.py > kanit\log\akis_ozet.log 2>&1"
    cmd /c "docker compose exec -T araclar python analiz/grafikler.py > kanit\log\grafikler.log 2>&1"
    Get-Content (Join-Path $Log "grafikler.log") -Encoding UTF8 | ForEach-Object { Yaz "    $_" }
}
if ($Adimlar -contains "grafik") { Bitti "grafik" }
if ($Adimlar -contains "pano") {
    Yaz "── PANO (Z9): http://localhost:8501" "Cyan"
    DC "--profile servis up -d pano-app" | Out-Null
    Start-Sleep -Seconds 25
    Ekran "http://localhost:8501/" "kanit\pano-1.png" 1500 1400
}
if ($Adimlar -contains "pano") { Bitti "pano" }
Copy-Item (Join-Path $Kok "kanit\olcumler.csv") (Join-Path $Log "olcumler-yedek.csv") -ErrorAction SilentlyContinue
Yaz ("════ BİTTİ · toplam {0:N0} dk · kanıtlar: kanit\ · pano: http://localhost:8501 ════" -f ((Get-Date) - $BAS).TotalMinutes) "Cyan"
