"""Paramètres du pipeline, lus dans les variables d'environnement (voir .env.example)."""
import logging
import os
from pathlib import Path


def _flag(name: str, default: str) -> bool:
    return os.environ.get(name, default).strip().lower() in {"1", "true", "yes", "oui"}


# Kafka
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_MEASURES = os.environ.get("KAFKA_TOPIC_MEASURES", "meteo.measures")
TOPIC_REJECTS = os.environ.get("KAFKA_TOPIC_REJECTS", "meteo.rejects")
KAFKA_PARTITIONS = int(os.environ.get("KAFKA_PARTITIONS", "3"))
CONSUMER_GROUP = os.environ.get("KAFKA_CONSUMER_GROUP", "meteo-consumer")

# PostgreSQL et Redis
POSTGRES = {
    "host": os.environ.get("POSTGRES_HOST", "localhost"),
    "port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "dbname": os.environ.get("POSTGRES_DB", "meteo"),
    "user": os.environ.get("POSTGRES_USER", "meteo"),
    "password": os.environ.get("POSTGRES_PASSWORD", ""),
}
REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))

# API Open-Meteo
ARCHIVE_URL = os.environ.get("OPEN_METEO_ARCHIVE_URL", "https://archive-api.open-meteo.com/v1/archive")
FORECAST_URL = os.environ.get("OPEN_METEO_FORECAST_URL", "https://api.open-meteo.com/v1/forecast")
HTTP_TIMEOUT_SECONDS = float(os.environ.get("HTTP_TIMEOUT_SECONDS", "10"))
HTTP_MAX_RETRIES = int(os.environ.get("HTTP_MAX_RETRIES", "5"))

# Lots : profondeur de l'historique et couche brute
HISTORY_DAYS = int(os.environ.get("HISTORY_DAYS", "35"))
RAW_HISTORY_DIR = Path(os.environ.get("RAW_DIR", "data/raw")) / "history"
SAMPLE_DIR = Path(os.environ.get("SAMPLE_DIR", "data/sample"))

# Flux
SIMULATION = _flag("SIMULATION", "true")
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "900"))
SIM_INTERVAL_SECONDS = max(1.0, float(os.environ.get("SIM_INTERVAL_SECONDS", "2")))
SIM_INVALID_EVERY = int(os.environ.get("SIM_INVALID_EVERY", "25"))


def setup_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
