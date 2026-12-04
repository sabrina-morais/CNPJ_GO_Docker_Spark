FROM apache/spark:4.0.1
USER root
RUN python3 -m pip install --no-cache-dir \
    "psycopg[binary]" \
    "numpy==1.26.4"
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
USER 185
