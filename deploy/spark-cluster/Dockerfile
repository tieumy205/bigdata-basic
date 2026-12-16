FROM eclipse-temurin:21-jre-jammy@sha256:a1f290685211bdddc1bae17d9de360807e6e2c21db84111d9420416786905e9c AS java
FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark PYTHONPATH=/app/src PYSPARK_PYTHON=/usr/local/bin/python SPARK_CONF_DIR=/app/conf
ENV PATH="/opt/java/openjdk/bin:/usr/local/lib/python3.12/site-packages/pyspark/bin:${PATH}"
COPY --from=python_packages / /usr/local/lib/python3.12/site-packages/
COPY --from=spark_jars /*.jar /usr/local/lib/python3.12/site-packages/pyspark/jars/
RUN python -c "import sys,h5py,numpy,pandas,pyarrow,pyspark,fsspec; assert sys.version_info[:2] == (3,12) and (pyspark.__version__,pyarrow.__version__,h5py.__version__,numpy.__version__)==('4.3.0','26.0.1','3.16.0','2.5.5')"
WORKDIR /app
COPY --from=pipeline_src / /app/src
COPY --from=cluster_tools /upload_raw.py /app/
COPY submit.py /app/
COPY spark-defaults.conf /app/conf/
