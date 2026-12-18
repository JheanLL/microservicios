import os

import httpx

url = os.getenv("LAB_GATEWAY", "http://gateway:8000")
response = httpx.get(url + "/tienda/cancha-detalle/1", headers={"X-API-KEY": "clave2026"}, timeout=6)
print(response.status_code, response.json())
assert response.status_code == 200
assert response.json()["stock"] == "No disponible temporalmente"
