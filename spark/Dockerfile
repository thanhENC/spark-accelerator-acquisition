# Spark 4.1.2 + Iceberg 1.11 (REST catalog, S3FileIO) + Apache DataFusion Comet 1.3.0 on the
# classpath (idle unless a run turns its plugin on) + Apache Gluten 1.8.0 / Velox in /opt/gluten
# (only gluten runs put it on the driver class path). No storage keys are baked in.
ARG SPARK_VERSION=4.1.2
FROM eclipse-temurin:17-jdk AS build
ARG ICEBERG_VERSION=1.11.0
ARG COMET_VERSION=1.3.0
ARG GLUTEN_VERSION=1.8.0
ARG HADOOP_VERSION=3.4.2
ARG AWS_SDK_VERSION=2.44.4
WORKDIR /build
RUN set -eux; mkdir lib compile gluten; \
    M=https://repo1.maven.org/maven2; \
    for url in \
      $M/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/$ICEBERG_VERSION/iceberg-spark-runtime-4.1_2.13-$ICEBERG_VERSION.jar \
      $M/org/apache/iceberg/iceberg-aws-bundle/$ICEBERG_VERSION/iceberg-aws-bundle-$ICEBERG_VERSION.jar \
      $M/org/apache/hadoop/hadoop-aws/$HADOOP_VERSION/hadoop-aws-$HADOOP_VERSION.jar \
      $M/software/amazon/awssdk/s3-transfer-manager/$AWS_SDK_VERSION/s3-transfer-manager-$AWS_SDK_VERSION.jar \
      $M/org/apache/datafusion/comet-spark-spark4.1_2.13/$COMET_VERSION/comet-spark-spark4.1_2.13-$COMET_VERSION.jar \
    ; do curl -fsSL "$url" -o "lib/$(basename "$url")"; done; \
    curl -fsSL $M/org/apache/hadoop/hadoop-client-api/$HADOOP_VERSION/hadoop-client-api-$HADOOP_VERSION.jar -o compile/hadoop-client-api.jar; \
    G=https://downloads.apache.org/gluten/$GLUTEN_VERSION/apache-gluten-$GLUTEN_VERSION-bin-spark-4.1.tar.gz; \
    curl -fsSL "$G" -o g.tgz; curl -fsSL "$G.sha512" -o g.sha512; \
    [ "$(sha512sum g.tgz | cut -d' ' -f1)" = "$(awk '{print $1}' g.sha512)" ]; \
    tar xzf g.tgz -C gluten; find gluten -name '*.jar' | sed 's/^/gluten jar: /'
COPY bridge/src/ src/
RUN set -eux; javac --release 17 -cp 'lib/*:compile/*' -d classes $(find src -name '*.java'); \
    jar cf lib/lab-comet-bridge.jar -C classes .; \
    mkdir -p /opt/gluten; find gluten -name '*.jar' -exec cp {} /opt/gluten/ \;

FROM apache/spark:${SPARK_VERSION}-python3
USER root
RUN pip install --no-cache-dir duckdb==1.4.1 2>/dev/null || pip install --no-cache-dir --break-system-packages duckdb==1.4.1
COPY --from=build /build/lib/ /opt/spark/jars/
COPY --from=build /opt/gluten/ /opt/gluten/
RUN chmod 644 /opt/spark/jars/*.jar /opt/gluten/*.jar
# What the Spark Connect Python client needs (bench/run-connect.sh)
RUN pip install --no-cache-dir 'pandas>=2.2,<3' 'pyarrow>=15' 'grpcio>=1.76' 'grpcio-status>=1.76' 'googleapis-common-protos>=1.71' 'zstandard>=0.25'
USER 185
