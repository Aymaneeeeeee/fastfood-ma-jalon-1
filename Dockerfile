# syntax=docker/dockerfile:1
FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu AS spark-python
USER root

RUN <<'SH'
cat > /usr/local/bin/fetch_artifact.py <<'PY'
import shutil
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen

url, destination = sys.argv[1:]
sources = [url]
if '/maven2/' in url:
    artifact = url.split('/maven2/', 1)[1]
    sources += [base + artifact for base in (
        'https://repo1.maven.org/maven2/',
        'https://maven-central.storage-download.googleapis.com/maven2/',
        'https://repo.maven.apache.org/maven2/')]
for attempt in range(5):
    for source in dict.fromkeys(sources):
        try:
            with urlopen(Request(source, headers={'User-Agent': 'FastFood-ma-build'}), timeout=60) as response:
                with Path(destination).open('wb') as output:
                    shutil.copyfileobj(response, output)
            sys.exit(0)
        except OSError as error:
            print(f'Download attempt {attempt + 1}: {source}: {error}', flush=True)
    if attempt < 4:
        time.sleep(2 ** (attempt + 1))
sys.exit('Could not download artifact after retries')
PY
SH

FROM spark-python AS storage
ARG TARGETARCH
RUN set -eu; \
    for pair in minio:RELEASE.2025-09-07T16-13-09Z mc:RELEASE.2025-08-13T08-35-41Z; do \
        tool="${pair%%:*}"; tag="${pair#*:}"; \
        asset="$tool.linux-$TARGETARCH.$tag"; \
        url="https://github.com/minio/$tool/releases/download/$tag/$asset"; \
        python3 /usr/local/bin/fetch_artifact.py "$url" "/tmp/$asset"; \
        python3 /usr/local/bin/fetch_artifact.py "$url.sha256sum" "/tmp/$asset.sha256sum"; \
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
    && python3 /usr/local/bin/fetch_artifact.py https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar /opt/deps/graphframes.jar \
    && python3 /usr/local/bin/fetch_artifact.py https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/deps/hadoop-aws.jar \
    && python3 /usr/local/bin/fetch_artifact.py https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/deps/aws-java-sdk-bundle.jar

# L'import Python de GraphFrames passe par pyspark.ml.
RUN /opt/venv/bin/pip install --no-cache-dir numpy==1.26.4 pyspark==3.5.6 kafka-python==2.2.15 delta-spark==3.2.0

# Resolve connectors once during the build, not concurrently in two Drivers.
# Runtime starts need no Maven downloads and cannot race over Ivy's cache.
RUN printf 'print("connectors ready")\n' > /tmp/resolve_connectors.py \
    && /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,io.delta:delta-spark_2.12:3.2.0 /tmp/resolve_connectors.py \
    && cp /root/.ivy2/jars/*.jar /opt/deps/ \
    && rm /tmp/resolve_connectors.py
