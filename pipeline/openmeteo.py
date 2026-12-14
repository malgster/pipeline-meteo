"""Client HTTP Open-Meteo : délai maximal par requête, nouvelles tentatives sur 429 et 5xx."""
import logging
import random
import time
from datetime import date, datetime, timezone

import requests

from . import config
from .cleaning import OPEN_METEO_VARIABLES, to_iso_utc
from .stations import Station

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
MAX_BACKOFF_SECONDS = 60
# Unités demandées explicitement : le nettoyage vérifie quand même celles annoncées dans la réponse.
COMMON_PARAMS = {
    "timezone": "GMT",
    "temperature_unit": "celsius",
    "wind_speed_unit": "kmh",
    "precipitation_unit": "mm",
}


class ApiError(RuntimeError):
    """L'API n'a pas répondu correctement après toutes les tentatives."""


def _backoff(attempt: int, retry_after: str | None) -> float:
    """Délai avant la tentative suivante : Retry-After s'il est donné, sinon exponentiel avec un peu d'aléa."""
    if retry_after and retry_after.isdigit():
        return min(float(retry_after), MAX_BACKOFF_SECONDS)
    return min(2**attempt, MAX_BACKOFF_SECONDS) + random.uniform(0, 1)


def get_json(url: str, params: dict) -> dict:
    last_error = ""
    for attempt in range(1, config.HTTP_MAX_RETRIES + 1):
        retry_after = None
        try:
            response = requests.get(url, params=params, timeout=config.HTTP_TIMEOUT_SECONDS)
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_error = f"erreur réseau: {exc}"
        else:
            if response.ok:
                try:
                    return response.json()
                except ValueError:
                    raise ApiError("réponse non JSON") from None
            if response.status_code not in RETRYABLE_STATUS:
                raise ApiError(f"HTTP {response.status_code}: {response.text[:200]}")
            last_error = f"HTTP {response.status_code}"
            retry_after = response.headers.get("Retry-After")
        if attempt < config.HTTP_MAX_RETRIES:
            delay = _backoff(attempt, retry_after)
            log.warning("%s (tentative %d/%d), nouvel essai dans %.1f s",
                        last_error, attempt, config.HTTP_MAX_RETRIES, delay)
            time.sleep(delay)
    raise ApiError(f"échec après {config.HTTP_MAX_RETRIES} tentatives: {last_error}")


def _location(station: Station) -> dict:
    return {"latitude": station.latitude, "longitude": station.longitude}


def fetch_history(station: Station, start: date, end: date) -> dict:
    """Historique horaire d'une station, sous forme d'enregistrement brut à conserver tel quel."""
    params = {
        **_location(station),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(OPEN_METEO_VARIABLES),
        **COMMON_PARAMS,
    }
    response = get_json(config.ARCHIVE_URL, params)
    return {
        "fetched_at": to_iso_utc(datetime.now(timezone.utc)),
        "station_id": station.station_id,
        "url": config.ARCHIVE_URL,
        "params": params,
        "response": response,
    }


def fetch_current(station: Station) -> dict:
    """Conditions actuelles d'une station (pas de 15 minutes)."""
    params = {**_location(station), "current": ",".join(OPEN_METEO_VARIABLES), **COMMON_PARAMS}
    return get_json(config.FORECAST_URL, params)
