# JupyterLab + PySpark (local mode) + Kafka connector + GraphFrames.
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
# Slow / unstable connection: PySpark (317 MB) can be downloaded beforehand
# into jupyter/wheels/ with a resumable download (curl.exe -C -). If it is there,
# it is installed from that file instead of being fetched from PyPI.
COPY wheels/ /tmp/wheels/
RUN if [ -f /tmp/wheels/pyspark-3.5.3.tar.gz ]; then \
        pip install --no-cache-dir --default-timeout=120 --retries 10 py4j==0.10.9.7 \
     && pip install --no-cache-dir --no-deps /tmp/wheels/pyspark-3.5.3.tar.gz; \
    fi \
 && pip install --no-cache-dir --default-timeout=120 --retries 10 -r /tmp/requirements.txt \
 && rm -rf /tmp/wheels

# Download the Kafka connector and GraphFrames jars at build time, so the notebooks
# work even without internet access during the lab.
COPY warmup.py /tmp/warmup.py
RUN python /tmp/warmup.py

WORKDIR /workspace
EXPOSE 8888 4040
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", \
     "--IdentityProvider.token=", "--ServerApp.root_dir=/workspace"]
