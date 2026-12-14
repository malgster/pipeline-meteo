"""Points de mesure suivis. Open-Meteo travaille par coordonnées : chaque « station » est une ville."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Station:
    station_id: str
    name: str
    latitude: float
    longitude: float


STATIONS = (
    Station("paris", "Paris", 48.8566, 2.3522),
    Station("lyon", "Lyon", 45.7640, 4.8357),
    Station("marseille", "Marseille", 43.2965, 5.3698),
    Station("lille", "Lille", 50.6292, 3.0573),
    Station("brest", "Brest", 48.3904, -4.4861),
)

STATIONS_BY_ID = {station.station_id: station for station in STATIONS}
