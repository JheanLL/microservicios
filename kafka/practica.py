"""Prácticas de Kafka sobre los brokers del laboratorio."""
import argparse
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource

from common.events import BROKERS, PAYMENTS, producer, publish


def admin():
    return AdminClient({"bootstrap.servers": BROKERS})


@contextmanager
def consumer(group, **settings):
    client = Consumer({"bootstrap.servers": BROKERS, "group.id": group,
                       "enable.auto.commit": False, "auto.offset.reset": "earliest",
                       "session.timeout.ms": 6000, "heartbeat.interval.ms": 2000, **settings})
    try:
        yield client
    finally:
        client.close()


def wait(check, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(0.25)
    raise TimeoutError("No se cumplió la condición de Kafka dentro del plazo.")


def read(client, seconds=10):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        message = client.poll(0.5)
        if message is not None and not message.error():
            return message
    raise TimeoutError("No se recibió el registro esperado.")


def claves():
    client = producer()
    run = uuid4().hex[:8]
    for number in range(1, 11):
        key = f"pedido-{number}"
        record = publish(client, "pedidos", key, {"lote": run, "pedido": number})
        print(f"{key:10} partición={record.partition()} offset={record.offset()}")
        if number == 1:
            first = record.partition()
    repeat = publish(client, "pedidos", "pedido-1", {"lote": run, "pedido": 1, "revision": 2})
    assert repeat.partition() == first
    print(f"pedido-1 (repetido) partición={repeat.partition()} offset={repeat.offset()}")


def retencion():
    from tests.integracion import main as comprobar_pago

    cluster_admin = admin()
    config = ConfigResource("TOPIC", PAYMENTS)
    settings = cluster_admin.describe_configs([config])[config].result()
    assert settings["retention.ms"].value == "60000"
    assert settings["cleanup.policy"].value == "delete"
    partitions = cluster_admin.list_topics(PAYMENTS, timeout=5).topics[PAYMENTS].partitions
    with consumer(f"verificar-retencion-{uuid4().hex}", **{"auto.offset.reset": "error"}) as probe:
        # Empezar donde termina cada partición para leer solo eventos nuevos.
        starts = []
        for partition in partitions:
            part = TopicPartition(PAYMENTS, partition)
            _, high = probe.get_watermark_offsets(part, timeout=5)
            starts.append(TopicPartition(PAYMENTS, partition, high))
        probe.assign(starts)

        payment = comprobar_pago()
        transaction = payment["transaccion_id"]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            record = read(probe, seconds=max(0.5, deadline - time.monotonic()))
            if json.loads(record.value())["transaccion_id"] == transaction:
                break
        else:
            raise AssertionError("No se encontró el resultado del pago simulado en Kafka.")

        part = TopicPartition(PAYMENTS, record.partition())
        start = time.monotonic()
        print(f"topic={PAYMENTS} retention.ms=60000 partición={part.partition} "
              f"reserva={payment['reserva_id']} transacción={transaction} offset_original={record.offset()}")
        for second in range(95):
            time.sleep(max(0, start + second - time.monotonic()))
            low, high = probe.get_watermark_offsets(part, timeout=5)
            removed = low > record.offset()
            print(f"T+{second:02d}s earliest={low} latest={high} "
                  f"original={'eliminado' if removed else 'disponible'}")
            if removed:
                return
    raise AssertionError("El offset del pago sigue disponible después de la retención.")


def compactacion():
    key = uuid4().hex
    client = producer()
    first = publish(client, "usuario-plan", key, {"plan": "free"})
    last = publish(client, "usuario-plan", key, {"plan": "pro"})
    time.sleep(1.3)
    part = TopicPartition(first.topic(), first.partition(), first.offset())
    client.produce(part.topic, partition=part.partition, key="roll-" + key, value="{}")
    assert client.flush(8) == 0
    with consumer("verificar-compactacion") as probe:
        def check():
            probe.assign([part])
            values = []
            deadline = time.monotonic() + 1.5
            while time.monotonic() < deadline:
                message = probe.poll(0.2)
                if message is None or message.error():
                    continue
                if message.key() == key.encode():
                    values.append(json.loads(message.value())["plan"])
                if message.offset() > last.offset():
                    break
            print(f"clave={key[:8]} valores visibles={values}")
            return values == ["pro"]
        wait(check, 45)


def commit_manual(crash=False):
    database = os.getenv("LAB_STATE", "/laboratorio/consumo.db")
    run = os.getenv("LAB_RUN", "demo")
    group = "commit-manual-" + run
    with sqlite3.connect(database) as db, consumer(group) as reader:
        db.execute("CREATE TABLE IF NOT EXISTS hechos (id TEXT PRIMARY KEY)")
        reader.subscribe(["pedidos"])
        if crash:
            publish(producer(), "pedidos", run, {"lote_manual": run})
        for _ in range(100):
            batch = reader.consume(num_messages=8, timeout=2)
            offsets = {}
            found = False
            for message in batch:
                if message.error():
                    raise KafkaException(message.error())
                if json.loads(message.value()).get("lote_manual") == run:
                    key = f"{message.topic()}:{message.partition()}:{message.offset()}"
                    cursor = db.execute("INSERT OR IGNORE INTO hechos VALUES (?)", (key,))
                    db.commit()
                    found = True
                    print(f"offset={message.offset()} efecto={'nuevo' if cursor.rowcount else 'ya aplicado'}", flush=True)
                    if crash:
                        print("Cierre abrupto antes de confirmar el lote.", flush=True)
                        os._exit(23)
                offsets[message.partition()] = TopicPartition(message.topic(), message.partition(), message.offset() + 1)
            if offsets:
                reader.commit(offsets=list(offsets.values()), asynchronous=False)
            if found:
                print("Lote confirmado. El offset puede repetirse y su efecto queda deduplicado.")
                return
    raise TimeoutError("No apareció el registro de la prueba de commit manual.")


def grupos():
    from contextlib import ExitStack

    with ExitStack() as stack:
        clients = []
        for count in (2, 3):
            while len(clients) < count:
                reader = stack.enter_context(consumer("billing", **{"session.timeout.ms": 6000}))
                reader.subscribe(["pedidos"])
                clients.append(reader)

            def assigned():
                for item in clients:
                    item.poll(0.15)
                values = [sorted(p.partition for p in item.assignment()) for item in clients]
                return values if all(values) and sorted(sum(values, [])) == [0, 1, 2] else None

            print(f"billing con {count} consumidores: {wait(assigned, 60)}")
            for item in clients:
                offsets = [part for part in item.position(item.assignment()) if part.offset >= 0]
                if offsets:
                    item.commit(asynchronous=False, offsets=offsets)


def cluster(partition=0):
    metadata = admin().list_topics("pedidos", timeout=8)
    print("Brokers:", sorted(metadata.brokers))
    for item in metadata.topics["pedidos"].partitions.values():
        print(f"partición={item.id} líder={item.leader} réplicas={item.replicas} ISR={item.isrs}")
    return metadata.topics["pedidos"].partitions[partition].leader


def wait_leader(previous):
    cluster_admin = admin()

    def elected():
        metadata = cluster_admin.list_topics("pedidos", timeout=5)
        part = metadata.topics["pedidos"].partitions[0]
        return part.leader if part.leader > 0 and part.leader != int(previous) else None
    print(f"Nuevo líder: {wait(elected, 45)}")
    cluster()


def wait_isr():
    cluster_admin = admin()

    def ready():
        metadata = cluster_admin.list_topics("pedidos", timeout=5)
        return len(metadata.brokers) == 3 and all(len(part.isrs) >= 2 for part in metadata.topics["pedidos"].partitions.values())
    wait(ready, 45)
    cluster()


def failover_record(run):
    client = producer(retries=5)
    result = []
    client.produce("pedidos", partition=0, key=run, value="{}",
                   on_delivery=lambda error, message: result.append((error, message)))
    assert client.flush(9) == 0 and result and result[0][0] is None, result
    print(f"confirmado acks=all partición=0 offset={result[0][1].offset()} clave={run}")


def retry_record(run):
    debug = {"debug": "msg"} if os.getenv("LAB_KAFKA_DEBUG") == "1" else {}
    client = producer(retries=5, **debug, **{"delivery.timeout.ms": 9000, "request.timeout.ms": 1500, "socket.timeout.ms": 1000})
    publish(client, "pedidos", "preparacion-" + run, {"preparacion": True})
    print("Productor listo para la pausa del líder", flush=True)
    time.sleep(2)
    result = []
    client.produce("pedidos", partition=0, key=run, value="{}",
                   on_delivery=lambda error, message: result.append((error, message)))
    assert client.flush(10) == 0 and result and result[0][0] is None, result
    print(f"productor idempotente retries=5 delivery.timeout.ms=9000 offset={result[0][1].offset()}")


def count_key(run, expected):
    with consumer("inspeccion-" + uuid4().hex, **{"isolation.level": "read_committed"}) as reader:
        part = TopicPartition("pedidos", 0, 0)
        def watermarks():
            try:
                return reader.get_watermark_offsets(part, timeout=5)
            except KafkaException as error:
                if error.args[0].code() != KafkaError.OFFSET_NOT_AVAILABLE:
                    raise
                return None

        low, high = wait(watermarks, 30)
        if low == high:
            raise AssertionError("Partición vacía.")
        part.offset = low
        reader.assign([part])
        count = 0
        while True:
            message = read(reader)
            count += message.key() == run.encode()
            if message.offset() >= high - 1:
                break
        print(f"clave={run} registros visibles={count}")
        assert count == expected


def transactions():
    run = uuid4().hex
    source = publish(producer(), "pedidos", run, {"pedido": run})
    group = "transaccion-" + run
    client = producer(**{"transactional.id": "godeporte-" + run})
    client.init_transactions(20)
    part = TopicPartition(source.topic(), source.partition(), source.offset())
    with consumer(group, **{"isolation.level": "read_committed"}) as reader:
        reader.assign([part])
        message = read(reader)
        offset = TopicPartition(message.topic(), message.partition(), message.offset() + 1)
        for abort in (True, False):
            client.begin_transaction()
            client.produce("pedidos-procesados", partition=0, key=run,
                           value=json.dumps({**json.loads(message.value()), "procesado": True}))
            assert client.flush(8) == 0
            client.send_offsets_to_transaction([offset], reader.consumer_group_metadata(), 12)
            if abort:
                client.abort_transaction(12)
            else:
                client.commit_transaction(12)
            committed = reader.committed([part], timeout=8)[0].offset
            with consumer("ver-transacciones", **{"isolation.level": "read_committed", "enable.partition.eof": True}) as check:
                check.assign([TopicPartition("pedidos-procesados", 0, 0)])
                visible = 0
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    result = check.poll(0.5)
                    if result is None:
                        continue
                    if result.error():
                        if result.error().code() == KafkaError._PARTITION_EOF:
                            break
                        raise KafkaException(result.error())
                    visible += result.key() == run.encode()
                else:
                    raise TimeoutError("No se alcanzó el final del topic transaccional.")
            print(f"{'ABORT' if abort else 'COMMIT'} visibles={visible} offset_confirmado={committed}")
            assert visible == (0 if abort else 1)
            assert committed < 0 if abort else committed == offset.offset


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("ejercicio")
    parser.add_argument("argumentos", nargs="*")
    args = parser.parse_args()
    commands = {"claves": claves, "retencion": retencion, "compactacion": compactacion,
                "grupos": grupos, "cluster": cluster, "commit-manual": commit_manual,
                "esperar-lider": wait_leader, "esperar-isr": wait_isr,
                "transacciones": transactions, "failover": failover_record, "reintento": retry_record,
                "contar": lambda key, expected: count_key(key, int(expected)),
                "crash": lambda: commit_manual(True)}
    if args.ejercicio not in commands:
        parser.error("Opciones: " + ", ".join(commands))
    commands[args.ejercicio](*args.argumentos)


if __name__ == "__main__":
    main()
