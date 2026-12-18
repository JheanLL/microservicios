import os
import sqlite3
from contextlib import asynccontextmanager
from threading import Event, Thread
from datetime import date, datetime, time, timedelta, timezone
from typing import Literal
import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, constr
import database as db
from common.events import PAYMENTS, RESERVATIONS, consume
from common.outbox import outbox_lifespan

@asynccontextmanager
async def lifespan(app):
    stop = Event()
    thread = Thread(target=consume, args=(PAYMENTS, "godeporte-reservas", db.aplicar_pago, stop), daemon=True)
    thread.start()
    try:
        async with outbox_lifespan(db.get_connection, RESERVATIONS)(app):
            yield
    finally:
        stop.set()
        thread.join(5)


app = FastAPI(title='GoDeporte - Reservas', lifespan=lifespan)
LIMA = timezone(timedelta(hours=-5))
HORAS = tuple(f"{hora:02d}:00" for hora in range(8, 23))
PAGOS_URL = os.getenv('MS_PAGOS_URL', 'http://127.0.0.1:8003')

class Reserva(BaseModel):
    cancha_id: int = Field(gt=0)
    cancha_nombre: constr(strip_whitespace=True, min_length=1)
    cliente_nombre: constr(strip_whitespace=True, min_length=1)
    fecha: date
    hora: constr(strip_whitespace=True, min_length=1)
    monto: float = Field(gt=0, allow_inf_nan=False)
    usuario_id: str = Field(min_length=1)

class Pago(BaseModel):
    metodo_pago: Literal['Yape', 'Plin', 'Tarjeta', 'Transferencia'] = 'Yape'
    simulacion_resultado: Literal['auto', 'forzar_aprobado', 'forzar_rechazado'] = 'auto'

@app.get('/reservas/health')
def salud():
    with db.get_connection() as conexion:
        conexion.execute('SELECT 1 FROM reservas LIMIT 1')
    return dict(status='UP', service='ms-reservas', port=5002, database='sqlite')

@app.get('/reservas/disponibilidad/{cancha_id}')
def disponibilidad(cancha_id: int, fecha: date | None = None):
    fecha = fecha or datetime.now(LIMA).date()
    ocupadas = db.horas_ocupadas(cancha_id, fecha.isoformat())
    libres = [hora for hora in HORAS if hora not in ocupadas
              and datetime.combine(fecha, time.fromisoformat(hora), LIMA) > datetime.now(LIMA)]
    return {"fecha": fecha, "stock": len(libres), "horarios": libres}


@app.get('/reservas/{reserva_id}')
def consultar(reserva_id: int):
    reserva = db.obtener_reserva(reserva_id)
    if reserva is None:
        raise HTTPException(404, 'Reserva no encontrada.')
    return reserva

@app.post('/reservas/', status_code=201)
def crear(datos: Reserva):
    if datos.hora not in HORAS:
        raise HTTPException(422, "Elige una hora entre 08:00 y 22:00.")
    if datetime.combine(datos.fecha, time.fromisoformat(datos.hora), LIMA) <= datetime.now(LIMA):
        raise HTTPException(422, "El horario debe ser futuro.")
    try:
        reserva = db.crear_reserva(**datos.model_dump(mode='json'))
    except sqlite3.IntegrityError as error:
        raise HTTPException(409, 'La cancha ya está reservada en ese horario.') from error
    return {'reserva': reserva}


@app.post('/reservas/{reserva_id}/pagar', status_code=202)
def pagar(reserva_id: int, datos: Pago):
    reserva = consultar(reserva_id)
    if reserva['estado'] != 'PENDIENTE':
        raise HTTPException(409, 'La reserva ya no está pendiente.')
    payload = {k: reserva[k] for k in ('cliente_nombre', 'monto')}
    payload.update(reserva_id=reserva_id, **datos.model_dump())
    try:
        respuesta = requests.post(f'{PAGOS_URL}/pagos/procesar', json=payload, timeout=2)
    except requests.RequestException as error:
        raise HTTPException(503, 'Pagos no está disponible.') from error
    if respuesta.status_code != 200:
        raise HTTPException(respuesta.status_code, 'Pagos no pudo procesar la solicitud.')
    return {'reserva': reserva, 'detalle_pago': respuesta.json()}
