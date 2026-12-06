# Build context = repository root:  docker build -f api/Dockerfile -t playsynapse-api .
FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml .
COPY playsynapse ./playsynapse
COPY api ./api

RUN pip install --no-cache-dir -r api/requirements.txt \
    && pip install --no-cache-dir --no-deps . \
    && useradd --system --no-create-home apiuser

USER apiuser
EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/api/v1/health', timeout=3)"

CMD ["uvicorn", "api.app.main:app", "--host", "0.0.0.0", "--port", "8000"]
