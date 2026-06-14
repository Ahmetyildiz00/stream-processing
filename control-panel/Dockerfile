FROM python:3.11-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends wget \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

EXPOSE 8090

# uvicorn ile FastAPI; SSE icin tek worker yeterli (her istek kendi consumer'ini acar).
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8090"]
