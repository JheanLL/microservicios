import os
from pathlib import Path
from secrets import token_bytes

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic

from common.events import BROKERS, PAYMENTS, RESERVATIONS

PAYMENT_RETENTION = {"cleanup.policy": "delete", "retention.ms": "60000", "segment.ms": "1000"}

TOPICS = {
    PAYMENTS: (3, 2, {"min.insync.replicas": "2", **PAYMENT_RETENTION}),
    RESERVATIONS: (3, 2, {"min.insync.replicas": "2"}),
    "pedidos": (3, 2, {"min.insync.replicas": "2"}),
    "pedidos-procesados": (3, 2, {"min.insync.replicas": "2"}),
    "eventos-usuario": (3, 1, {}),
    "usuario-plan": (3, 2, {"cleanup.policy": "compact", "segment.ms": "1000",
                            "min.cleanable.dirty.ratio": "0.01", "max.compaction.lag.ms": "5000"}),
}


def setup():
    admin = AdminClient({"bootstrap.servers": BROKERS})
    topics = [NewTopic(name, partitions, replicas, config=config)
              for name, (partitions, replicas, config) in TOPICS.items()]
    for name, result in admin.create_topics(topics, operation_timeout=25, request_timeout=32).items():
        try:
            result.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        print(f"Topic listo: {name}")

    payments_config = ConfigResource("TOPIC", PAYMENTS, incremental_configs=[
        ConfigEntry(key, value, incremental_operation=AlterConfigOpType.SET)
        for key, value in PAYMENT_RETENTION.items()
    ])
    admin.incremental_alter_configs([payments_config], request_timeout=10)[payments_config].result()

    path = os.getenv("JWT_KEY_PATH")
    if path:
        try:
            with Path(path).open("xb") as stream:
                stream.write(token_bytes(32))
        except FileExistsError:
            pass


if __name__ == "__main__":
    setup()
