"""Mode simulation : rejoue l'historique de la couche brute, sans réseau et sans attendre.

À chaque pas, chaque station reçoit une mesure horodatée « maintenant » dont les valeurs sont
prises, dans l'ordre et en boucle, dans son historique. Des messages invalides peuvent être
injectés pour montrer le topic de rejets.
"""
import json
from datetime import datetime
from pathlib import Path

from . import raw
from .cleaning import InvalidMeasure, InvalidResponse, from_hourly_response, to_iso_utc, validate

# Chaque variante produit un message que le consommateur doit rejeter, pour une raison différente.
_INVALID_VARIANTS = (
    lambda c: json.dumps({**c, "humidity_pct": 150}),           # hors plage
    lambda c: json.dumps({**c, "temperature_c": "chaud"}),      # mauvais type
    lambda c: json.dumps({**c, "station_id": "atlantide"}),     # station inconnue
    lambda c: json.dumps({**c, "measured_at": "hier soir"}),    # date illisible
    lambda c: "{ceci n'est pas du JSON",                        # JSON invalide
)
INVALID_VARIANT_COUNT = len(_INVALID_VARIANTS)


def load_templates(raw_dir: Path, sample_dir: Path) -> dict[str, list[dict]]:
    """Mesures valides de l'historique par station : couche brute, ou à défaut l'échantillon versionné."""
    records = raw.read_records(raw_dir) or raw.read_records(sample_dir)
    by_station: dict[str, dict[str, dict]] = {}
    for record in records:
        try:
            candidates = from_hourly_response(record["response"], record["station_id"])
        except (KeyError, TypeError, InvalidResponse):
            continue
        for candidate in candidates:
            try:
                validate(candidate)
            except InvalidMeasure:
                continue
            by_station.setdefault(candidate["station_id"], {})[candidate["measured_at"]] = candidate
    if not by_station:
        raise RuntimeError(f"aucun historique à rejouer dans {raw_dir} ni {sample_dir}")
    return {station: [rows[key] for key in sorted(rows)] for station, rows in by_station.items()}


def tick_messages(templates: dict[str, list[dict]], tick: int, now: datetime) -> list[tuple[str, dict]]:
    """Messages (clé, valeur) d'un pas de simulation : une mesure par station, horodatée `now`."""
    measured_at = to_iso_utc(now)
    return [
        (station_id, {**candidates[tick % len(candidates)], "measured_at": measured_at})
        for station_id, candidates in sorted(templates.items())
    ]


def corrupt(candidate: dict, variant: int) -> str:
    """Version invalide d'un message, sérialisée."""
    return _INVALID_VARIANTS[variant % INVALID_VARIANT_COUNT](candidate)
