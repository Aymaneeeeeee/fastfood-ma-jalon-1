FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu AS spark-python
USER root

FROM spark-python AS storage
ARG TARGETARCH
RUN set -eu; \
    for pair in minio:RELEASE.2025-09-07T16-13-09Z mc:RELEASE.2025-08-13T08-35-41Z; do \
        tool="${pair%%:*}"; tag="${pair#*:}"; \
        asset="$tool.linux-$TARGETARCH.$tag"; \
        url="https://github.com/minio/$tool/releases/download/$tag/$asset"; \
        python3 -c "from urllib.request import urlretrieve; urlretrieve('$url', '/tmp/$asset'); urlretrieve('$url.sha256sum', '/tmp/$asset.sha256sum')"; \
        expected="$(cut -d ' ' -f 1 "/tmp/$asset.sha256sum")"; \
        printf '%s  %s\n' "$expected" "/tmp/$asset" | sha256sum -c -; \
        install -m 0755 "/tmp/$asset" "/usr/local/bin/$tool"; \
        rm "/tmp/$asset" "/tmp/$asset.sha256sum"; \
    done

FROM spark-python AS jupyter
ENV PATH="/opt/venv/bin:${PATH}"

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-venv \
    && python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir jupyterlab==4.4.7 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# GraphFrames 0.8.3 pour Spark 3.5 / Scala 2.12 ; Hadoop AWS 3.3.4 comme Spark.
RUN mkdir -p /opt/deps \
    && python3 -c "from urllib.request import urlretrieve; m='https://repo.maven.apache.org/maven2/'; s='https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/'; urlretrieve(s+'graphframes-0.8.3-spark3.5-s_2.12.jar','/opt/deps/graphframes.jar'); urlretrieve(m+'org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar','/opt/deps/hadoop-aws.jar'); urlretrieve(m+'com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar','/opt/deps/aws-java-sdk-bundle.jar')"

# L'import Python de GraphFrames passe par pyspark.ml.
RUN /opt/venv/bin/pip install --no-cache-dir numpy==1.26.4 pyspark==3.5.6 kafka-python==2.2.15 delta-spark==3.2.0

# Resolve connectors once during the build, not concurrently in two Drivers.
# Runtime starts need no Maven downloads and cannot race over Ivy's cache.
RUN printf 'print("connectors ready")\n' > /tmp/resolve_connectors.py \
    && /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,io.delta:delta-spark_2.12:3.2.0 /tmp/resolve_connectors.py \
    && cp /root/.ivy2/jars/*.jar /opt/deps/ \
    && rm /tmp/resolve_connectors.py
