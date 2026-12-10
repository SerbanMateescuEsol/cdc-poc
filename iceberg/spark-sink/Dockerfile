FROM python:3.11-slim-bookworm

ENV ICEBERG_VERSION=1.6.1 \
    SPARK_VERSION=3.5 \
    SCALA_VERSION=2.12 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    PATH="/usr/local/lib/python3.11/site-packages/pyspark/bin:${PATH}"

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/jars
RUN curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}-${ICEBERG_VERSION}.jar" \
      -o "iceberg-spark-runtime.jar" \
 && curl -fsSL \
      "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      -o "iceberg-aws-bundle.jar"

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY sink.py .

ENV PYSPARK_SUBMIT_ARGS="--jars /opt/jars/iceberg-spark-runtime.jar,/opt/jars/iceberg-aws-bundle.jar pyspark-shell" \
    SPARK_JARS="/opt/jars/iceberg-spark-runtime.jar,/opt/jars/iceberg-aws-bundle.jar"

CMD ["python", "-u", "sink.py"]
