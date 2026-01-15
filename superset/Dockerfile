FROM apache/superset:2.1.0

USER root

# Cài driver Trino + Postgres metadata (pin version để Superset nhận EngineSpec)
RUN pip install --no-cache-dir \
    psycopg2-binary \
    trino \
    "sqlalchemy-trino==0.5.0"

# Init script
COPY superset-init.sh /app/superset-init.sh
RUN chmod +x /app/superset-init.sh

# Superset config
COPY superset_config.py /app/superset_config.py
ENV SUPERSET_CONFIG_PATH=/app/superset_config.py

USER superset

ENTRYPOINT ["/app/superset-init.sh"]
