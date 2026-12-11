# Kitteki Spark imajı + akış hattının MongoDB'ye yazması ve küçük sonuçları CSV'ye almak için iki kütüphane.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir pymongo==4.10.1 pandas==2.2.3 \
 || pip3 install --no-cache-dir --break-system-packages pymongo==4.10.1 pandas==2.2.3
# pkill (deney betiği akış işini durdurmak için kullanır) — imajda yoksa kur
RUN command -v pkill >/dev/null 2>&1 || (apt-get update && apt-get install -y --no-install-recommends procps && rm -rf /var/lib/apt/lists/*)
