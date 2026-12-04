FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    CANTEEN_AB_DB=/app/var/canteen_ab.sqlite3 \
    CANTEEN_AB_CONFIG_DIR=/app/configs \
    CANTEEN_AB_EXPORT_DIR=/app/var/exports

COPY src ./src
COPY configs ./configs
COPY sample_data ./sample_data
COPY tests ./tests
COPY README.md ./README.md
COPY pyproject.toml ./pyproject.toml

RUN mkdir -p /app/var/exports

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD ["python3", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)"]

CMD ["python3", "-m", "campus_canteen_ab.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
