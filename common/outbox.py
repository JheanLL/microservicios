import json
from contextlib import asynccontextmanager
from threading import Event, Thread

from common.events import producer, publish


def outbox_lifespan(connect, topic):
    @asynccontextmanager
    async def lifespan(_app):
        stop = Event()

        def relay():
            client = producer()
            while not stop.is_set():
                try:
                    with connect() as conn:
                        rows = conn.execute("SELECT id, clave, evento FROM outbox ORDER BY id LIMIT 25").fetchall()
                    for row in rows:
                        publish(client, topic, row["clave"], json.loads(row["evento"]))
                        with connect() as conn:
                            conn.execute("DELETE FROM outbox WHERE id=?", (row["id"],))
                except Exception as error:
                    print(f"Publicación pendiente en {topic}: {type(error).__name__}")
                stop.wait(0.4)

        thread = Thread(target=relay, daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join(10)

    return lifespan
