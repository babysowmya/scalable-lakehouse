FROM apache/spark:3.5.0

USER root

RUN pip install --no-cache-dir --no-deps delta-spark==3.0.0 \
    && pip install --no-cache-dir importlib_metadata pytest==7.4.4

USER spark