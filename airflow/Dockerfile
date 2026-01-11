FROM apache/airflow:2.7.0-python3.9

USER root
RUN apt-get update && apt-get install -y gcc python3-dev

USER airflow

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Initialiser la base de données Airflow au démarrage
RUN airflow db init