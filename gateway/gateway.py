import asyncio
import os
import time
from datetime import date
from contextlib import asynccontextmanager
from hmac import compare_digest
from pathlib import Path

import httpx
import jwt
from fastapi import Depends, FastAPI, HTTPException, Request, Response, Security
from fastapi.responses import FileResponse
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer

from pydantic import BaseModel, Field

from common.security import verify

SERVICES = {
    "auth": ("ms-auth", 8004),
    "canchas": ("ms-canchas", 5001),
    "reservas": ("ms-reservas", 5002),
    "pagos": ("ms-pagos", 8003),
    "notificaciones": ("ms-notificaciones", 8005),
}
revoked = {}
bearer = HTTPBearer(auto_error=False)
course_key = APIKeyHeader(name="X-API-KEY", auto_error=False)


@asynccontextmanager
async def lifespan(app):
    async with httpx.AsyncClient(timeout=2.5) as client:
        app.state.client = client
        yield


app = FastAPI(title="GoDeporte · Gateway local", lifespan=lifespan)


def authorizer(credentials: HTTPAuthorizationCredentials | None = Security(bearer)):
    if credentials is None:
        raise HTTPException(401, "Se requiere un token Bearer", headers={"WWW-Authenticate": "Bearer"})
    try:
        claims = verify(credentials.credentials)
    except jwt.InvalidTokenError as error:
        raise HTTPException(401, "Token inválido o expirado") from error
    if claims["jti"] in revoked:
        raise HTTPException(401, "Sesión revocada")
    return claims


def admin(claims=Depends(authorizer)):
    if claims["role"] != "admin":
        raise HTTPException(403, "Se requiere rol administrador")
    return claims


def api_key(value: str | None = Security(course_key)):
    if not compare_digest((value or "").encode(), b"clave2026"):
        raise HTTPException(403, "API Key incorrecta o ausente")


def url(service, path):
    host, port = SERVICES[service]
    return os.getenv(f"MS_{service.upper()}_URL", f"http://{host}:{port}") + path


async def upstream(request, service, path, **kwargs):
    return await request.app.state.client.request(
        request.method, url(service, path), follow_redirects=False, **kwargs)


async def proxy(request, service, path):
    try:
        response = await upstream(request, service, path, params=list(request.query_params.multi_items()),
                                  content=await request.body(),
                                  headers={"Content-Type": request.headers.get("Content-Type", "application/json")})
    except httpx.RequestError as error:
        raise HTTPException(503, f"Servicio {service} no disponible") from error
    return Response(response.content, status_code=response.status_code,
                    media_type=response.headers.get("Content-Type", "application/json"))


@app.get("/", include_in_schema=False)
def interface():
    return FileResponse(Path(__file__).with_name("index.html"))


@app.get("/health")
def health():
    return {"estado": "UP", "servicio": "gateway"}


@app.get("/tienda/canchas", dependencies=[Depends(api_key)])
async def catalogo(request: Request):
    return await proxy(request, "canchas", "/canchas/")


@app.get("/tienda/cancha-detalle/{cancha_id}", dependencies=[Depends(api_key)])
async def detalle(request: Request, cancha_id: int):
    cancha, cupo = await asyncio.gather(
        upstream(request, "canchas", f"/canchas/{cancha_id}"),
        upstream(request, "reservas", f"/reservas/disponibilidad/{cancha_id}",
                 params=list(request.query_params.multi_items())),
        return_exceptions=True,
    )
    if isinstance(cancha, Exception):
        raise HTTPException(503, "Catálogo no disponible") from cancha
    if cancha.status_code != 200:
        raise HTTPException(cancha.status_code, "No se pudo consultar la cancha")
    if isinstance(cupo, httpx.RequestError) or isinstance(cupo, httpx.Response) and cupo.status_code >= 500:
        return {**cancha.json(), "stock": "No disponible temporalmente"}
    if isinstance(cupo, Exception):
        raise cupo
    if cupo.status_code != 200:
        raise HTTPException(cupo.status_code, "No se pudo consultar la disponibilidad")
    return {**cancha.json(), **cupo.json()}


class Login(BaseModel):
    correo: str = Field(min_length=5)
    password: str = Field(min_length=1)


class Registration(Login):
    nombre: str = Field(min_length=1)


class BookingRequest(BaseModel):
    cancha_id: int = Field(gt=0)
    fecha: date
    hora: str = Field(pattern=r"^\d{2}:00$")


@app.post("/auth/registro", status_code=201)
async def registro(request: Request, _data: Registration):
    return await proxy(request, "auth", "/auth/registro")


@app.post("/auth/login")
async def login(request: Request, _data: Login):
    return await proxy(request, "auth", "/auth/login")


@app.post("/auth/logout")
def logout(claims=Depends(authorizer)):
    now = time.time()
    for jti, expiry in list(revoked.items()):
        if expiry <= now:
            del revoked[jti]
    revoked[claims["jti"]] = claims["exp"]
    return {"mensaje": "Sesión cerrada"}


@app.get("/api/perfil")
def perfil(claims=Depends(authorizer)):
    return {"usuario_id": claims["sub"], "rol": claims["role"]}


@app.post("/canchas/", dependencies=[Depends(admin)])
async def crear_cancha(request: Request):
    return await proxy(request, "canchas", "/canchas/")


@app.get("/reservas/{reserva_id}")
async def reserva(request: Request, reserva_id: int, claims=Depends(authorizer)):
    return await owned_reservation(request, reserva_id, claims)


async def owned_reservation(request, reserva_id, claims):
    response = await request.app.state.client.get(url("reservas", f"/reservas/{reserva_id}"))
    if response.status_code != 200:
        raise HTTPException(response.status_code, "Reserva no encontrada")
    if response.json().get("usuario_id") != claims["sub"] and claims["role"] != "admin":
        raise HTTPException(404, "Reserva no encontrada")
    return response.json()


@app.post("/reservas/", status_code=201)
async def crear_reserva(request: Request, data: BookingRequest, claims=Depends(authorizer)):
    response = await request.app.state.client.get(url("canchas", f"/canchas/{data.cancha_id}"))
    if response.status_code != 200:
        raise HTTPException(response.status_code, "No se pudo consultar la cancha")
    cancha = response.json()
    result = await upstream(request, "reservas", "/reservas/", json={
        **data.model_dump(mode="json"), "cancha_nombre": cancha["nombre"], "monto": cancha["tarifa"],
        "usuario_id": claims["sub"], "cliente_nombre": claims["name"],
    })
    return Response(result.content, status_code=result.status_code, media_type="application/json")


@app.post("/reservas/{reserva_id}/pagar")
async def pagar(request: Request, reserva_id: int, claims=Depends(authorizer)):
    await owned_reservation(request, reserva_id, claims)
    return await proxy(request, "reservas", f"/reservas/{reserva_id}/pagar")


@app.get("/pagos/", dependencies=[Depends(admin)])
async def pagos(request: Request):
    return await proxy(request, "pagos", "/pagos/")


@app.get("/notificaciones/", dependencies=[Depends(admin)])
async def notificaciones(request: Request):
    return await proxy(request, "notificaciones", "/notificaciones/")


@app.get("/servicios/{service}/health")
async def servicio(request: Request, service: str):
    if service not in SERVICES:
        raise HTTPException(404, "Servicio no encontrado")
    return await proxy(request, service, f"/{service}/health")


@app.exception_handler(httpx.RequestError)
async def unavailable(_request, _error):
    return Response('{"detail":"Servicio interno no disponible"}', status_code=503, media_type="application/json")
