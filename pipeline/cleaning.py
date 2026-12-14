"""Nettoyage et validation des mesures, communs au chargement par lots et au flux.

Une mesure « candidate » a le format des messages Kafka :
    {"station_id": "paris", "measured_at": "2026-12-14T22:00:00Z", "temperature_c": 11.1,
     "humidity_pct": 86, "precipitation_mm": 0.0, "wind_speed_kmh": 8.9}
`validate` la transforme en `Measure`, ou lève `InvalidMeasure` dont le message est la raison du rejet.
"""
import json
import math
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

from .stations import STATIONS_BY_ID

# Champ interne -> (variable Open-Meteo, minimum, maximum). Bornes physiques plausibles.
FIELDS = {
    "temperature_c": ("temperature_2m", -90.0, 60.0),
    "humidity_pct": ("relative_humidity_2m", 0.0, 100.0),
    "precipitation_mm": ("precipitation", 0.0, 500.0),
    "wind_speed_kmh": ("wind_speed_10m", 0.0, 500.0),
}
OPEN_METEO_VARIABLES = tuple(variable for variable, _, _ in FIELDS.values())

# Unité annoncée par Open-Meteo -> conversion vers l'unité interne (°C, %, mm, km/h).
UNIT_CONVERTERS = {
    "°C": lambda v: v,
    "°F": lambda v: (v - 32) * 5 / 9,
    "%": lambda v: v,
    "mm": lambda v: v,
    "inch": lambda v: v * 25.4,
    "km/h": lambda v: v,
    "m/s": lambda v: v * 3.6,
    "mp/h": lambda v: v * 1.609344,
    "kn": lambda v: v * 1.852,
}

# Écart d'horloge toléré avant de juger un horodatage « dans le futur ».
FUTURE_TOLERANCE = timedelta(minutes=5)


class InvalidMeasure(ValueError):
    """Mesure refusée ; le message de l'exception est la raison du rejet."""


class InvalidResponse(ValueError):
    """Réponse de l'API inexploitable dans son ensemble."""


@dataclass(frozen=True)
class Measure:
    station_id: str
    measured_at: datetime
    temperature_c: float | None
    humidity_pct: float | None
    precipitation_mm: float | None
    wind_speed_kmh: float | None

    def to_message(self) -> dict:
        message = asdict(self)
        message["measured_at"] = to_iso_utc(self.measured_at)
        return message


def to_iso_utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(value) -> datetime:
    """Horodatage ISO 8601 -> datetime UTC. Sans fuseau, l'heure est lue en UTC (l'API est appelée avec timezone=GMT)."""
    if not isinstance(value, str):
        raise InvalidMeasure(f"horodatage absent ou non textuel: {value!r}")
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        raise InvalidMeasure(f"horodatage illisible: {value!r}") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _number(name: str, value) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise InvalidMeasure(f"{name} n'est pas un nombre: {value!r}")
    if math.isnan(value) or math.isinf(value):
        raise InvalidMeasure(f"{name} n'est pas un nombre fini: {value!r}")
    _, low, high = FIELDS[name]
    if not low <= value <= high:
        raise InvalidMeasure(f"{name} hors plage [{low}, {high}]: {value}")
    return round(float(value), 2)


def validate(candidate, now: datetime | None = None) -> Measure:
    """Contrôle une mesure candidate : station connue, date UTC passée, nombres dans leurs plages."""
    if not isinstance(candidate, dict):
        raise InvalidMeasure("la mesure n'est pas un objet JSON")
    station_id = candidate.get("station_id")
    if not isinstance(station_id, str) or station_id not in STATIONS_BY_ID:
        raise InvalidMeasure(f"station inconnue: {station_id!r}")
    measured_at = parse_utc(candidate.get("measured_at"))
    now = now or datetime.now(timezone.utc)
    if measured_at > now + FUTURE_TOLERANCE:
        raise InvalidMeasure(f"horodatage dans le futur: {to_iso_utc(measured_at)}")
    values = {name: _number(name, candidate.get(name)) for name in FIELDS}
    if all(value is None for value in values.values()):
        raise InvalidMeasure("aucune valeur mesurée")
    return Measure(station_id, measured_at, **values)


def parse_message(raw: bytes | None) -> Measure:
    """Valeur d'un message Kafka -> Measure."""
    if raw is None:
        raise InvalidMeasure("message vide")
    try:
        candidate = json.loads(raw)
    except ValueError:
        raise InvalidMeasure("message non JSON") from None
    return validate(candidate)


def deduplicate(measures: list[Measure]) -> tuple[list[Measure], int]:
    """Garde une mesure par clé naturelle (la dernière lue) ; renvoie aussi le nombre de doublons écartés."""
    unique = {(m.station_id, m.measured_at): m for m in measures}
    return list(unique.values()), len(measures) - len(unique)


def _check_utc(response: dict) -> None:
    offset = response.get("utc_offset_seconds", 0)
    if offset != 0:
        raise InvalidResponse(f"réponse hors UTC (décalage de {offset} s)")


def _converters(units: dict) -> dict:
    converters = {}
    for name, (variable, _, _) in FIELDS.items():
        unit = units.get(variable)
        if unit not in UNIT_CONVERTERS:
            raise InvalidResponse(f"unité inconnue pour {variable}: {unit!r}")
        converters[name] = UNIT_CONVERTERS[unit]
    return converters


def _convert(converter, value):
    """Convertit les nombres ; laisse le reste tel quel pour que `validate` le rejette avec sa raison."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return converter(value)
    return value


def from_hourly_response(response: dict, station_id: str, until: datetime | None = None) -> list[dict]:
    """Aplatit la réponse horaire d'Open-Meteo en mesures candidates, une par heure.

    Les heures postérieures à `until` sont écartées : l'API renvoie la journée entière, futur compris.
    """
    try:
        hourly, units = response["hourly"], response["hourly_units"]
        times = hourly["time"]
    except (KeyError, TypeError) as exc:
        raise InvalidResponse(f"bloc hourly absent ou mal formé: {exc!r}") from None
    _check_utc(response)
    converters = _converters(units)

    candidates = []
    for index, time_value in enumerate(times):
        candidate = {"station_id": station_id, "measured_at": time_value}
        try:
            moment = parse_utc(time_value)
        except InvalidMeasure:
            pass  # horodatage gardé tel quel : validate rejettera la ligne avec la raison
        else:
            if until is not None and moment > until:
                continue
            candidate["measured_at"] = to_iso_utc(moment)
        for name, (variable, _, _) in FIELDS.items():
            series = hourly.get(variable) or []
            value = series[index] if index < len(series) else None
            candidate[name] = _convert(converters[name], value)
        candidates.append(candidate)
    return candidates


def from_current_response(response: dict, station_id: str) -> dict:
    """Réponse « current » d'Open-Meteo -> une mesure candidate."""
    try:
        current, units = response["current"], response["current_units"]
        time_value = current["time"]
    except (KeyError, TypeError) as exc:
        raise InvalidResponse(f"bloc current absent ou mal formé: {exc!r}") from None
    _check_utc(response)
    converters = _converters(units)

    try:
        measured_at = to_iso_utc(parse_utc(time_value))
    except InvalidMeasure:
        measured_at = time_value
    candidate = {"station_id": station_id, "measured_at": measured_at}
    for name, (variable, _, _) in FIELDS.items():
        candidate[name] = _convert(converters[name], current.get(variable))
    return candidate
