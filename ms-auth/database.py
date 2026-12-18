# Base de datos local SQLite para ms-auth (usuarios)
import os
import hashlib
from hmac import compare_digest
from secrets import token_hex
import sqlite3

DB_FILE = os.getenv(
    "AUTH_DB_PATH",
    os.path.join(os.path.dirname(__file__), "auth.db")
)


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_FILE, timeout=5.0)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_connection() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS usuarios (
                usuario_id INTEGER PRIMARY KEY AUTOINCREMENT,
                nombre TEXT NOT NULL,
                correo TEXT UNIQUE NOT NULL,
                password TEXT NOT NULL
            );
        """)
        if "role" not in {row[1] for row in conn.execute("PRAGMA table_info(usuarios)")}:
            conn.execute("ALTER TABLE usuarios ADD COLUMN role TEXT NOT NULL DEFAULT 'cliente'")
        conn.commit()


def password_hash(password, salt):
    return hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), 600_000).hex()


def crear_usuario(nombre: str, correo: str, password: str) -> dict:
    salt = token_hex(16)
    stored = f"pbkdf2${salt}${password_hash(password, salt)}"
    with get_connection() as conn:
        cursor = conn.execute(
            "INSERT INTO usuarios (nombre, correo, password) VALUES (?, ?, ?)",
            (nombre.strip(), correo.strip().lower(), stored),
        )
        conn.commit()
        usuario_id = cursor.lastrowid
    return {
        "usuario_id": usuario_id,
        "nombre": nombre.strip(),
        "correo": correo.strip().lower(),
    }


def autenticar_usuario(correo: str, password: str) -> dict | None:
    with get_connection() as conn:
        row = conn.execute(
            "SELECT usuario_id, nombre, correo, role, password FROM usuarios WHERE correo = ?",
            (correo.strip().lower(),),
        ).fetchone()
        if not row:
            return None
        user = dict(row)
        stored = user.pop("password")
        if stored.startswith("pbkdf2$"):
            _, salt, digest = stored.split("$")
            return user if compare_digest(password_hash(password, salt), digest) else None
        if not compare_digest(password.encode(), stored.encode()):
            return None
        salt = token_hex(16)
        upgraded = f"pbkdf2${salt}${password_hash(password, salt)}"
        conn.execute("UPDATE usuarios SET password=? WHERE usuario_id=?", (upgraded, user["usuario_id"]))
        return user


init_db()
