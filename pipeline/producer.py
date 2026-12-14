"""Producteur Kafka : conditions actuelles d'Open-Meteo (mode réel) ou rejeu de l'historique (mode simulation).

Chaque mesure est publiée avec la station pour clé : toutes les mesures d'une station vont dans la
même partition et restent dans l'ordre.
"""
import argparse
import json
import logging
import signal
import threading
from datetime import datetime, timezone

from confluent_kafka import Producer

from . import config, openmeteo, simulation
from .cleaning import InvalidResponse, from_current_response
from .kafka_topics import ensure_topics
from .stations import STATIONS

log = logging.getLogger("producer")


def build_producer() -> Producer:
    # Producteur idempotent : une nouvelle tentative réseau ne duplique pas le message dans le topic.
    return Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 20,
    })


def _on_delivery(error, message) -> None:
    if error is not None:
        log.error("message non livré (clé %s): %s", message.key(), error)


def publish(producer: Producer, key: str, value: dict | str) -> None:
    payload = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    producer.produce(config.TOPIC_MEASURES, key=key.encode("utf-8"), value=payload.encode("utf-8"),
                     on_delivery=_on_delivery)
    producer.poll(0)


def run_live(producer: Producer, stop: threading.Event) -> None:
    log.info("mode réel: interrogation d'Open-Meteo toutes les %.0f s", config.POLL_INTERVAL_SECONDS)
    while not stop.is_set():
        for station in STATIONS:
            try:
                candidate = from_current_response(openmeteo.fetch_current(station), station.station_id)
            except (openmeteo.ApiError, InvalidResponse) as exc:
                log.error("station %s ignorée pour ce cycle: %s", station.station_id, exc)
                continue
            publish(producer, station.station_id, candidate)
        producer.flush(10)
        stop.wait(config.POLL_INTERVAL_SECONDS)


def run_simulation(producer: Producer, stop: threading.Event) -> None:
    templates = simulation.load_templates(config.RAW_HISTORY_DIR, config.SAMPLE_DIR)
    log.info("mode simulation: %d stations rejouées, un pas toutes les %.1f s, un message invalide sur %s",
             len(templates), config.SIM_INTERVAL_SECONDS, config.SIM_INVALID_EVERY or "aucun")
    tick, sent = 0, 0
    while not stop.is_set():
        for key, value in simulation.tick_messages(templates, tick, datetime.now(timezone.utc)):
            sent += 1
            if config.SIM_INVALID_EVERY and sent % config.SIM_INVALID_EVERY == 0:
                value = simulation.corrupt(value, sent // config.SIM_INVALID_EVERY)
            publish(producer, key, value)
        producer.flush(10)
        tick += 1
        stop.wait(config.SIM_INTERVAL_SECONDS)


def send_invalid(producer: Producer) -> None:
    """Publie un exemplaire de chaque message invalide, pour vérifier le topic de rejets."""
    base = {"station_id": "paris", "measured_at": datetime.now(timezone.utc).isoformat(),
            "temperature_c": 10.0, "humidity_pct": 80, "precipitation_mm": 0.0, "wind_speed_kmh": 12.0}
    for variant in range(simulation.INVALID_VARIANT_COUNT):
        publish(producer, "paris", simulation.corrupt(base, variant))
    producer.flush(10)
    log.info("%d messages invalides publiés", simulation.INVALID_VARIANT_COUNT)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--simulation", dest="simulation", action="store_true",
                      help="rejoue l'historique sans réseau (défaut si SIMULATION=true)")
    mode.add_argument("--live", dest="simulation", action="store_false",
                      help="interroge l'API Open-Meteo à intervalle régulier")
    parser.add_argument("--send-invalid", action="store_true",
                        help="publie un exemplaire de chaque message invalide puis s'arrête")
    parser.set_defaults(simulation=config.SIMULATION)
    args = parser.parse_args()
    config.setup_logging()

    ensure_topics()
    producer = build_producer()
    if args.send_invalid:
        send_invalid(producer)
        return

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    try:
        (run_simulation if args.simulation else run_live)(producer, stop)
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
