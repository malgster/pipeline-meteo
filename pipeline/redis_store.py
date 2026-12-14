"""Indicateurs du moment dans Redis, mis à jour de façon idempotente et recalculables depuis PostgreSQL."""
from datetime import datetime, timezone

import redis

from . import config
from .cleaning import Measure, to_iso_utc

LATEST_KEY = "meteo:latest:{}"            # HASH : dernière mesure d'une station
RANKING_KEY = "meteo:ranking:temperature"  # ZSET : stations classées par dernière température
COUNTS_KEY = "meteo:count:stream"          # HASH : mesures insérées par le flux, par station
REJECTS_KEY = "meteo:count:rejects"        # STRING : messages envoyés au topic de rejets
LAST_EVENT_KEY = "meteo:last_event_at"     # STRING : heure du dernier message traité

# N'écrit la dernière valeur d'une station que si elle est plus récente que celle stockée :
# rejouer un message ancien ou déjà traité ne change rien. Des horodatages ISO UTC de même
# format se comparent comme des chaînes. Le script Lua s'exécute de façon atomique.
_SET_LATEST = """
local stored = redis.call('HGET', KEYS[1], 'measured_at')
if stored and stored >= ARGV[1] then
  return 0
end
redis.call('HSET', KEYS[1], 'measured_at', ARGV[1], 'temperature_c', ARGV[2],
           'humidity_pct', ARGV[3], 'precipitation_mm', ARGV[4], 'wind_speed_kmh', ARGV[5])
if ARGV[2] == '' then
  redis.call('ZREM', KEYS[2], ARGV[6])
else
  redis.call('ZADD', KEYS[2], ARGV[2], ARGV[6])
end
return 1
"""


def _text(value: float | None) -> str:
    return "" if value is None else str(value)


def _now() -> str:
    return to_iso_utc(datetime.now(timezone.utc))


class RedisStore:
    def __init__(self) -> None:
        self.client = redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, decode_responses=True)
        self._set_latest = self.client.register_script(_SET_LATEST)

    # Écritures (consommateur)

    def set_latest(self, measure: Measure) -> bool:
        args = [
            to_iso_utc(measure.measured_at),
            _text(measure.temperature_c),
            _text(measure.humidity_pct),
            _text(measure.precipitation_mm),
            _text(measure.wind_speed_kmh),
            measure.station_id,
        ]
        return bool(self._set_latest(keys=[LATEST_KEY.format(measure.station_id), RANKING_KEY], args=args))

    def record(self, measure: Measure, inserted: bool) -> None:
        """Après l'écriture PostgreSQL : le compteur n'avance que si la ligne était nouvelle."""
        self.set_latest(measure)
        if inserted:
            self.client.hincrby(COUNTS_KEY, measure.station_id, 1)
        self.client.set(LAST_EVENT_KEY, _now())

    def record_reject(self) -> None:
        self.client.incr(REJECTS_KEY)
        self.client.set(LAST_EVENT_KEY, _now())

    def rebuild(self, latest: list[Measure], counts: dict[str, int]) -> None:
        """Recalcule les dernières valeurs et les compteurs depuis PostgreSQL, la source de vérité."""
        for measure in latest:
            self.set_latest(measure)
        with self.client.pipeline() as pipe:
            pipe.delete(COUNTS_KEY)
            if counts:
                pipe.hset(COUNTS_KEY, mapping=counts)
            pipe.execute()

    # Lectures (tableau de bord)

    def latest(self, station_id: str) -> dict[str, str]:
        return self.client.hgetall(LATEST_KEY.format(station_id))

    def ranking(self) -> list[tuple[str, float]]:
        return self.client.zrevrange(RANKING_KEY, 0, -1, withscores=True)

    def stream_counts(self) -> dict[str, int]:
        return {station: int(count) for station, count in self.client.hgetall(COUNTS_KEY).items()}

    def rejects(self) -> int:
        return int(self.client.get(REJECTS_KEY) or 0)

    def last_event(self) -> str | None:
        return self.client.get(LAST_EVENT_KEY)
