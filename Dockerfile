# Image unique pour le lot, le producteur, le consommateur et le tableau de bord.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline ./pipeline
COPY data/sample ./data/sample

# Utilisateur non root ; data/raw lui appartient pour que le volume de la couche brute soit inscriptible.
RUN useradd --create-home --uid 1000 app \
    && mkdir -p data/raw \
    && chown -R app:app data
USER app
