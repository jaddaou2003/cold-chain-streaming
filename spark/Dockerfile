FROM python:3.11-slim-bookworm
# Spark 3.5 needs a Java runtime (17 is supported)
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PYTHONUNBUFFERED=1 TZ=UTC
# The Kafka connector is downloaded from Maven on first start and cached in /opt/ivy (a volume)
CMD ["spark-submit", "--master", "local[*]", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", \
     "--conf", "spark.jars.ivy=/opt/ivy", \
     "--conf", "spark.driver.memory=1g", \
     "stream_job.py"]
