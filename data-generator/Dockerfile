FROM python:3.9-slim

# Installer les dépendances système pour snappy
RUN apt-get update && apt-get install -y \
    libsnappy-dev \
    gcc \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY generator.py .
COPY config.json .

CMD ["python", "generator.py"]
