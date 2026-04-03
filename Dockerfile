# Nedbank DE Challenge - Data Engineering Pipeline
FROM nedbank-de-challenge/base:1.0

# Fix SPARK_HOME path (pip installs to site-packages, base image points to dist-packages)
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
ENV PYSPARK_PYTHON=python3

# Pre-download Delta Lake JARs into the Ivy cache at build time
# so they are available at runtime with --network=none
COPY scripts/warm_delta_cache.py /tmp/warm_delta_cache.py
RUN python3 /tmp/warm_delta_cache.py

WORKDIR /app
COPY pipeline/ ./pipeline/
COPY config/ ./config/

RUN mkdir -p /data/output/bronze /data/output/silver /data/output/gold /data/output/stream_gold /tmp
RUN chmod -R 755 /app /data/output /tmp

CMD ["python", "pipeline/run_all.py"]
