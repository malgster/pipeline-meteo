"""Accès PostgreSQL : écritures idempotentes (ON CONFLICT) et lectures du tableau de bord."""
import hashlib
import json
from datetime import datetime

import psycopg
from psycopg import sql

from . import config
from .cleaning import FIELDS, Measure
from .stations import Station

_INSERT_MEASURE = """
    INSERT INTO measurements
        (station_id, measured_at, temperature_c, humidity_pct, precipitation_mm, wind_speed_kmh, source)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (station_id, measured_at) DO NOTHING
"""


def connect() -> psycopg.Connection:
    return psycopg.connect(**config.POSTGRES)


def _row(measure: Measure, source: str) -> tuple:
    return (
        measure.station_id, measure.measured_at, measure.temperature_c,
        measure.humidity_pct, measure.precipitation_mm, measure.wind_speed_kmh, source,
    )


def _float(value) -> float | None:
    return None if value is None else float(value)


def upsert_stations(conn: psycopg.Connection, stations: tuple[Station, ...]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO stations (station_id, name, latitude, longitude) VALUES (%s, %s, %s, %s)
            ON CONFLICT (station_id) DO UPDATE
               SET name = EXCLUDED.name, latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude
            """,
            [(s.station_id, s.name, s.latitude, s.longitude) for s in stations],
        )


def insert_measures(conn: psycopg.Connection, measures: list[Measure], source: str) -> int:
    """Insère un lot de mesures ; celles déjà présentes sont ignorées. Renvoie le nombre de lignes insérées."""
    if not measures:
        return 0
    with conn.cursor() as cur:
        cur.executemany(_INSERT_MEASURE, [_row(m, source) for m in measures])
        return cur.rowcount


def insert_measure(conn: psycopg.Connection, measure: Measure, source: str) -> bool:
    """Insère une mesure ; renvoie False si elle existait déjà (doublon ou message rejoué)."""
    with conn.cursor() as cur:
        cur.execute(_INSERT_MEASURE, _row(measure, source))
        return cur.rowcount == 1


def insert_reject(conn: psycopg.Connection, source: str, payload: dict, reason: str) -> None:
    text = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO rejected_measures (source, reason, payload, payload_hash)
            VALUES (%s, %s, %s::jsonb, %s)
            ON CONFLICT (source, payload_hash) DO NOTHING
            """,
            (source, reason, text, digest),
        )


def last_batch_timestamp(conn: psycopg.Connection, station_id: str) -> datetime | None:
    """Dernier horodatage chargé par lots pour une station : point de reprise du chargement incrémental."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT max(measured_at) FROM measurements WHERE station_id = %s AND source = 'batch'",
            (station_id,),
        )
        return cur.fetchone()[0]


def latest_measures(conn: psycopg.Connection) -> list[Measure]:
    """Dernière mesure de chaque station, pour recalculer Redis."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (station_id)
                   station_id, measured_at, temperature_c, humidity_pct, precipitation_mm, wind_speed_kmh
              FROM measurements
             ORDER BY station_id, measured_at DESC
            """
        )
        return [Measure(row[0], row[1], *(_float(v) for v in row[2:])) for row in cur.fetchall()]


def stream_counts(conn: psycopg.Connection) -> dict[str, int]:
    """Nombre de mesures insérées par le flux, par station, pour recalculer les compteurs Redis."""
    with conn.cursor() as cur:
        cur.execute("SELECT station_id, count(*) FROM measurements WHERE source = 'stream' GROUP BY station_id")
        return dict(cur.fetchall())


def time_bounds(conn: psycopg.Connection) -> tuple[datetime | None, datetime | None]:
    with conn.cursor() as cur:
        cur.execute("SELECT min(measured_at), max(measured_at) FROM measurements")
        return cur.fetchone()


def history(conn: psycopg.Connection, station_ids: list[str], column: str,
            start: datetime, end: datetime, bucket: str) -> list[tuple]:
    """Moyenne d'une mesure par station et par heure ou par jour (UTC) sur [start, end[."""
    if column not in FIELDS or bucket not in ("hour", "day"):
        raise ValueError(f"paramètre non autorisé: {column}, {bucket}")
    query = sql.SQL(
        """
        SELECT date_trunc(%s, measured_at, 'UTC') AS bucket, station_id, avg({column})::float
          FROM measurements
         WHERE station_id = ANY(%s) AND measured_at >= %s AND measured_at < %s AND {column} IS NOT NULL
         GROUP BY 1, 2
         ORDER BY 1
        """
    ).format(column=sql.Identifier(column))
    with conn.cursor() as cur:
        cur.execute(query, (bucket, station_ids, start, end))
        return cur.fetchall()


def source_summary(conn: psycopg.Connection) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT source, count(*), min(measured_at), max(measured_at) FROM measurements GROUP BY source ORDER BY source"
        )
        return cur.fetchall()


def reject_summary(conn: psycopg.Connection) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute("SELECT reason, count(*) FROM rejected_measures GROUP BY reason ORDER BY 2 DESC LIMIT 20")
        return cur.fetchall()
