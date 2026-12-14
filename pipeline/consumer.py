"""Consommateur Kafka : valide, écrit dans PostgreSQL, met à jour Redis, puis seulement valide l'offset.

Un message invalide part dans le topic de rejets sans arrêter le consommateur. Une panne passagère
(PostgreSQL, Redis ou Kafka indisponible) fait retraiter le même message, sans valider son offset.
"""
import json
import logging
import signal
import time
from datetime import datetime, timezone

import psycopg
import redis
from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition

from . import config, db
from .cleaning import InvalidMeasure, parse_message, to_iso_utc
from .kafka_topics import ensure_topics
from .redis_store import RedisStore
from .stations import STATIONS

log = logging.getLogger("consumer")

RETRY_DELAY_SECONDS = 5


class RejectNotDelivered(RuntimeError):
    """Kafka n'a pas confirmé l'écriture du message de rejet."""


# Pannes passagères : on attend, puis on retraite le même message.
TRANSIENT_ERRORS = (psycopg.OperationalError, redis.RedisError, KafkaException, RejectNotDelivered, BufferError)


def _position(message: Message) -> str:
    return f"{message.topic()}[{message.partition()}]@{message.offset()}"


class MeasureConsumer:
    def __init__(self) -> None:
        self.conn = db.connect()
        self.store = RedisStore()
        self.consumer = Consumer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.CONSUMER_GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        self.reject_producer = Producer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "acks": "all",
        })
        self.running = True

    def rebuild_indicators(self) -> None:
        """Au démarrage, Redis est recalculé depuis PostgreSQL : ce qu'une panne a pu fausser est corrigé."""
        db.upsert_stations(self.conn, STATIONS)
        latest = db.latest_measures(self.conn)
        counts = db.stream_counts(self.conn)
        self.conn.commit()
        self.store.rebuild(latest, counts)
        log.info("indicateurs Redis recalculés depuis PostgreSQL (%d stations)", len(latest))

    def run(self) -> None:
        self.consumer.subscribe([config.TOPIC_MEASURES])
        log.info("lecture du topic %s (groupe %s)", config.TOPIC_MEASURES, config.CONSUMER_GROUP)
        while self.running:
            message = self.consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                log.error("erreur Kafka: %s", message.error())
                continue
            try:
                self.handle(message)
            except TRANSIENT_ERRORS as exc:
                log.warning("panne passagère sur %s: %s ; nouvel essai dans %d s",
                            _position(message), exc, RETRY_DELAY_SECONDS)
                self.recover(message)

    def handle(self, message: Message) -> None:
        try:
            measure = parse_message(message.value())
        except InvalidMeasure as exc:
            self.reject(message, str(exc))
        else:
            try:
                inserted = db.insert_measure(self.conn, measure, "stream")
                self.conn.commit()
            except (psycopg.IntegrityError, psycopg.DataError) as exc:
                # Message valide en apparence mais refusé par une contrainte : on le rejette au lieu de boucler.
                self.conn.rollback()
                self.reject(message, f"refusée par PostgreSQL: {exc.diag.message_primary}")
            else:
                self.store.record(measure, inserted)
        # L'offset n'est validé qu'une fois PostgreSQL et Redis à jour, ou le rejet écrit.
        self.consumer.commit(message=message, asynchronous=False)

    def reject(self, message: Message, reason: str) -> None:
        value = message.value()
        payload = {
            "reason": reason,
            "rejected_at": to_iso_utc(datetime.now(timezone.utc)),
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "value": value.decode("utf-8", errors="replace") if value is not None else None,
        }
        self.reject_producer.produce(config.TOPIC_REJECTS, key=message.key(),
                                     value=json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        if self.reject_producer.flush(10) > 0:
            raise RejectNotDelivered("rejet non confirmé par Kafka")
        self.store.record_reject()
        log.info("message rejeté (%s): %s", _position(message), reason)

    def recover(self, message: Message) -> None:
        """Annule la transaction en cours, rouvre PostgreSQL si besoin et relit le message en échec."""
        if self.conn.closed:
            try:
                self.conn = db.connect()
            except psycopg.OperationalError as exc:
                log.warning("PostgreSQL toujours indisponible: %s", exc)
        else:
            self.conn.rollback()
        self.consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))
        time.sleep(RETRY_DELAY_SECONDS)

    def close(self) -> None:
        self.consumer.close()
        self.reject_producer.flush(10)
        self.conn.close()


def main() -> None:
    config.setup_logging()
    ensure_topics()
    worker = MeasureConsumer()

    def stop(*_) -> None:
        worker.running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        worker.rebuild_indicators()
        worker.run()
    finally:
        worker.close()


if __name__ == "__main__":
    main()
