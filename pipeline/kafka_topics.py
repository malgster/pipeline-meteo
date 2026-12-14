"""Création des topics, idempotente : la création automatique est désactivée sur le broker."""
import logging

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from . import config

log = logging.getLogger(__name__)


def ensure_topics() -> None:
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS})
    existing = admin.list_topics(timeout=15).topics
    missing = [
        NewTopic(topic, num_partitions=config.KAFKA_PARTITIONS, replication_factor=1)
        for topic in (config.TOPIC_MEASURES, config.TOPIC_REJECTS)
        if topic not in existing
    ]
    if not missing:
        return
    for topic, future in admin.create_topics(missing).items():
        try:
            future.result()
            log.info("topic créé: %s", topic)
        except KafkaException as exc:
            # Le producteur et le consommateur démarrent en même temps : l'un peut créer le topic avant l'autre.
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
