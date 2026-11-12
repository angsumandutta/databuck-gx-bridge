# Custom container for Dataproc Serverless (Spark runtime 2.2).
# Check Google's "Dataproc Serverless custom containers" doc for the latest
# required layout (user 'spark' uid 1099, tini, procps, PYSPARK_PYTHON).
FROM debian:12-slim

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      procps tini libjemalloc2 wget ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2

# Python via Miniforge
ENV CONDA_HOME=/opt/miniforge3
RUN wget -q https://github.com/conda-forge/miniforge/releases/latest/download/Miniforge3-Linux-x86_64.sh -O /tmp/mf.sh \
    && bash /tmp/mf.sh -b -p ${CONDA_HOME} && rm /tmp/mf.sh
ENV PATH=${CONDA_HOME}/bin:${PATH}
ENV PYSPARK_PYTHON=${CONDA_HOME}/bin/python

# Pin the GX and SDK versions in requirements.txt
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Your reusable converter/runner package (optional)
# COPY databuck_gx/ /opt/databuck_gx/
# ENV PYTHONPATH=/opt

RUN groupadd -g 1099 spark && useradd -u 1099 -g 1099 -d /home/spark -m spark
USER spark
