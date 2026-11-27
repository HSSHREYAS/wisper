FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MATSYAMITRA_API_HOST=0.0.0.0 \
    MATSYAMITRA_API_PORT=3000

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY analytics ./analytics
COPY run_api.py init_cloud_db.py ./

EXPOSE 3000

CMD ["sh", "-c", "uvicorn analytics.api.main:app --host 0.0.0.0 --port ${PORT:-3000}"]
