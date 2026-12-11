FROM python:3.12-slim
# Üretici, doğrulama ve arama örneği için gereken Python kütüphaneleri.
# (Grup B211210021: grafikler için matplotlib, pano için streamlit + plotly eklendi.)
# Bilgisayarınıza Python kurmanız gerekmez; hepsi bu kapsayıcının içinde çalışır.
# Yavaş bağlantı için: uzun zaman aşımı + yeniden deneme; paketler AYRI katmanlarda → biri inerse
# önbellekte kalır, derleme yarıda kesilirse yeniden çalıştırınca baştan indirilmez.
ENV PIP_DEFAULT_TIMEOUT=300 PIP_RETRIES=10 PIP_NO_CACHE_DIR=1
RUN pip install pandas==2.2.3 pyarrow==18.0.0
RUN pip install confluent-kafka==2.6.1 boto3==1.35.54 pymongo==4.10.1 elasticsearch==8.15.1
RUN pip install duckdb==1.1.3
RUN pip install matplotlib==3.9.2
RUN pip install streamlit==1.39.0 plotly==5.24.1
WORKDIR /kit
# DuckDB'nin S3 eklentisini imaja göm: kapsayıcı yeniden oluşturulunca yeniden indirilmesin,
# internet yokken de çalışsın (indirme ara sıra "Failed to read connection" ile düşüyordu).
RUN python -c "import duckdb; duckdb.sql('INSTALL httpfs'); duckdb.sql('LOAD httpfs'); print('httpfs hazır')"
