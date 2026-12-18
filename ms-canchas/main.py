from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, constr
import database as db

app = FastAPI(title="GoDeporte - Canchas")

class Cancha(BaseModel):
    nombre: constr(strip_whitespace=True, min_length=1)
    tarifa: float = Field(gt=0, allow_inf_nan=False)

@app.get('/canchas/health')
def salud():
    db.listar_canchas()
    return dict(status='UP', service='ms-canchas', port=5001, database='sqlite')

@app.post('/canchas/', status_code=201)
def crear(datos: Cancha):
    return db.crear_cancha(datos.nombre, datos.tarifa)

@app.get('/canchas/')
def listar():
    return db.listar_canchas()

@app.get('/canchas/{cancha_id}')
def consultar_cancha(cancha_id: int):
    cancha = db.obtener_cancha(cancha_id)
    if cancha is None:
        raise HTTPException(404, "Cancha no encontrada")
    return cancha
