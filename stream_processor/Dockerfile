FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml .
COPY playsynapse ./playsynapse
COPY stream_processor ./stream_processor

RUN pip install --no-cache-dir -r stream_processor/requirements.txt \
    && pip install --no-cache-dir --no-deps .

CMD ["python", "-m", "stream_processor.processor"]
