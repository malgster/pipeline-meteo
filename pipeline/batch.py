"""Chargement par lots de l'historique : API -> couche brute (JSON Lines) -> nettoyage -> PostgreSQL.

Idempotent : INSERT ... ON CONFLICT DO NOTHING sur la clé naturelle, rejets dédupliqués par hachage.
Incrémental : chaque station reprend au dernier horodatage chargé par lots.
"""
import argparse
import logging
from datetime import date, datetime, timedelta, timezone

import psycopg

from . import config, db, openmeteo, raw
from .cleaning import InvalidMeasure, InvalidResponse, deduplicate, from_hourly_response, validate
from .stations import STATIONS

log = logging.getLogger("batch")


def history_window(last_loaded: datetime | None, today: date) -> tuple[date, date]:
    """Dates à demander à l'API : depuis le jour du dernier chargement, sinon HISTORY_DAYS jours en arrière."""
    start = last_loaded.date() if last_loaded else today - timedelta(days=config.HISTORY_DAYS)
    return start, today


def extract(conn: psycopg.Connection) -> list[dict]:
    """Interroge l'API pour chaque station et conserve les réponses telles quelles dans la couche brute."""
    today = datetime.now(timezone.utc).date()
    records = []
    for station in STATIONS:
        start, end = history_window(db.last_batch_timestamp(conn, station.station_id), today)
        try:
            records.append(openmeteo.fetch_history(station, start, end))
        except openmeteo.ApiError as exc:
            # Même API pour toutes les stations : une panne vaut pour toutes, inutile d'attendre les suivantes.
            log.error("historique de %s non récupéré, extraction interrompue: %s", station.station_id, exc)
            break
    if records:
        path = raw.write_records(config.RAW_HISTORY_DIR, records)
        log.info("couche brute: %d réponses écrites dans %s", len(records), path)
    return records


def load(conn: psycopg.Connection, records: list[dict]) -> None:
    """Nettoie les réponses brutes et charge les nouvelles mesures ; les lignes invalides vont en table de rejets."""
    now = datetime.now(timezone.utc)
    for record in records:
        if not isinstance(record, dict):
            record = {"response": record}
        station_id = record.get("station_id")
        try:
            candidates = from_hourly_response(record["response"], station_id, until=now)
        except (KeyError, TypeError, InvalidResponse) as exc:
            summary = {"station_id": station_id, "fetched_at": record.get("fetched_at")}
            db.insert_reject(conn, "batch", summary, f"réponse inexploitable: {exc}")
            conn.commit()
            continue

        watermark = db.last_batch_timestamp(conn, station_id)
        valid, rejected, already_loaded = [], 0, 0
        for candidate in candidates:
            try:
                measure = validate(candidate, now)
            except InvalidMeasure as exc:
                db.insert_reject(conn, "batch", candidate, str(exc))
                rejected += 1
                continue
            if watermark and measure.measured_at <= watermark:
                already_loaded += 1
                continue
            valid.append(measure)

        unique, duplicates = deduplicate(valid)
        inserted = db.insert_measures(conn, unique, "batch")
        conn.commit()
        log.info("%s: %d lignes lues, %d rejetées, %d doublons, %d déjà chargées, %d insérées",
                 station_id, len(candidates), rejected, duplicates, already_loaded, inserted)


def refresh_sample() -> None:
    """Télécharge l'historique dans data/sample, l'échantillon utilisé sans réseau."""
    today = datetime.now(timezone.utc).date()
    start = today - timedelta(days=config.HISTORY_DAYS)
    records = [openmeteo.fetch_history(station, start, today) for station in STATIONS]
    path = raw.write_records(config.SAMPLE_DIR, records, filename="history.jsonl")
    log.info("échantillon écrit: %s", path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--offline", action="store_true",
                        help="charge l'échantillon versionné (data/sample) sans appeler l'API")
    parser.add_argument("--refresh-sample", action="store_true",
                        help="télécharge l'historique dans data/sample, sans toucher à PostgreSQL")
    args = parser.parse_args()
    config.setup_logging()

    if args.refresh_sample:
        refresh_sample()
        return

    with db.connect() as conn:
        db.upsert_stations(conn, STATIONS)
        conn.commit()
        records = [] if args.offline else extract(conn)
        if not records:
            log.warning("aucune donnée de l'API: chargement de l'échantillon %s", config.SAMPLE_DIR)
            records = raw.read_records(config.SAMPLE_DIR)
        load(conn, records)


if __name__ == "__main__":
    main()
