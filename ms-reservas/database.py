# Base de datos local SQLite para ms-reservas (disponibilidad y reservas)
import os
import sqlite3

DB_FILE = os.getenv(
    "RESERVAS_DB_PATH",
    os.path.join(os.path.dirname(__file__), "reservas.db")
)


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_FILE, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_connection() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS reservas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cancha_id INTEGER NOT NULL,
                cancha_nombre TEXT NOT NULL,
                cliente_nombre TEXT NOT NULL,
                fecha TEXT NOT NULL,
                hora TEXT NOT NULL,
                monto REAL NOT NULL,
                estado TEXT NOT NULL
            );
        """)
        columns = {row[1] for row in conn.execute("PRAGMA table_info(reservas)")}
        if "usuario_id" not in columns:
            conn.execute("ALTER TABLE reservas ADD COLUMN usuario_id TEXT")
        if "vence" not in columns:
            conn.execute("ALTER TABLE reservas ADD COLUMN vence INTEGER")
            conn.execute("UPDATE reservas SET vence=unixepoch()+600 WHERE estado='PENDIENTE'")
        conn.executescript("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_horario_activo ON reservas(cancha_id, fecha, hora)
                WHERE estado IN ('PENDIENTE','CONFIRMADA');
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY, clave TEXT NOT NULL, evento TEXT NOT NULL
            );
            CREATE TRIGGER IF NOT EXISTS reserva_evento AFTER UPDATE OF estado ON reservas
            WHEN NEW.estado='CONFIRMADA' AND OLD.estado='PENDIENTE'
            BEGIN
                INSERT INTO outbox (clave, evento) VALUES (NEW.id,
                    json_object('reserva_id', NEW.id, 'cliente_nombre', NEW.cliente_nombre));
            END;
        """)
        conn.commit()


def crear_reserva(
    cancha_id: int,
    cancha_nombre: str,
    cliente_nombre: str,
    fecha: str,
    hora: str,
    monto: float,
    usuario_id: str,
) -> dict:
    with get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE reservas SET estado='CANCELADA' WHERE estado='PENDIENTE' AND vence<=unixepoch()")
        cursor = conn.execute(
            """
            INSERT INTO reservas (
                cancha_id, cancha_nombre, cliente_nombre,
                fecha, hora, monto, estado, usuario_id, vence
            )
            VALUES (?, ?, ?, ?, ?, ?, 'PENDIENTE', ?, unixepoch()+600)
            """,
            (
                cancha_id,
                cancha_nombre.strip(),
                cliente_nombre.strip(),
                fecha.strip(),
                hora.strip(),
                float(monto),
                usuario_id,
            ),
        )
        conn.commit()
        reserva_id = cursor.lastrowid
    return obtener_reserva(reserva_id)


def obtener_reserva(reserva_id: int) -> dict | None:
    with get_connection() as conn:
        row = conn.execute(
            "SELECT * FROM reservas WHERE id = ?",
            (reserva_id,),
        ).fetchone()
    return dict(row) if row else None


def aplicar_pago(event):
    estado = "CONFIRMADA" if event["estado"] == "APROBADO" else "CANCELADA"
    with get_connection() as conn:
        conn.execute("""
            UPDATE reservas SET estado=? WHERE id=? AND estado='PENDIENTE' AND vence>unixepoch()
        """, (estado, event["reserva_id"]))


def horas_ocupadas(cancha_id, fecha):
    with get_connection() as conn:
        rows = conn.execute("""
            SELECT hora FROM reservas WHERE cancha_id=? AND fecha=?
              AND (estado='CONFIRMADA' OR (estado='PENDIENTE' AND vence>unixepoch()))
        """, (cancha_id, fecha)).fetchall()
    return {row["hora"] for row in rows}


init_db()
