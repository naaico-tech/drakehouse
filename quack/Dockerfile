# Quack server: stock DuckDB 2.0 with the lake attached and the configuration locked.
FROM python:3.12.16-slim

RUN pip install --no-cache-dir duckdb==2.0.1 cryptography==51.0.1 \
 && useradd --create-home --uid 10001 quack

USER quack
# Extensions are installed at build time, so the locked-down server never downloads anything.
RUN python -c "import duckdb; duckdb.connect().execute('INSTALL quack; INSTALL ducklake; INSTALL httpfs; INSTALL postgres')"

WORKDIR /app
COPY --chown=quack server.py smoke_test.py ./
CMD ["python", "server.py"]
