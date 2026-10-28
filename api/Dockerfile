# Image de l'API : Python + FastAPI
FROM python:3.11-slim

WORKDIR /app

# Les bibliothèques sont installées au build, pas à chaque démarrage du conteneur
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

EXPOSE 8000
# uvicorn est le serveur web qui fait tourner l'application FastAPI
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]