# LakeSail's Sail (a Rust engine on Apache DataFusion that speaks Spark Connect) and a PySpark
# Connect client, for the fourth candidate. The bench script runs unchanged against it.
FROM python:3.12-slim
ARG SAIL_VERSION=0.8.0
RUN pip install --no-cache-dir "pysail==${SAIL_VERSION}" "pyspark-client>=4.1,<4.2" && sail --version || true
