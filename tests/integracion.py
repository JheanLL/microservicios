"""Comprobación HTTP del flujo local a través del Gateway."""
import os
import time
from datetime import date, timedelta
from uuid import uuid4

import httpx

URL = os.getenv("LAB_GATEWAY", "http://gateway:8000")
API_KEY = {"X-API-KEY": "clave2026"}


def request(client, method, path, expected, **kwargs):
    response = client.request(method, path, **kwargs)
    assert response.status_code == expected, (path, response.status_code, response.text)
    print(f"{method} {path} → {expected}")
    return response.json()


def main():
    with httpx.Client(base_url=URL) as client:
        for service in ("auth", "canchas", "reservas", "pagos", "notificaciones"):
            request(client, "GET", f"/servicios/{service}/health", 200)
        request(client, "GET", "/tienda/canchas", 403)
        courts = request(client, "GET", "/tienda/canchas", 200, headers=API_KEY)
        assert len(courts) >= 3
        run = uuid4().hex
        credentials = {"correo": run + "@example.test", "password": "ficticia-" + run}
        request(client, "POST", "/auth/registro", 201, json={**credentials, "nombre": "Cliente demo"})
        login = request(client, "POST", "/auth/login", 200, json=credentials)
        headers = {"Authorization": "Bearer " + login["access_token"]}
        request(client, "GET", "/api/perfil", 401)
        request(client, "GET", "/api/perfil", 401, headers={"Authorization": "Bearer invalido"})
        request(client, "GET", "/api/perfil", 200, headers=headers)
        request(client, "POST", "/canchas/", 403, headers=headers, json={"nombre": "Ejemplo", "tarifa": 40})
        cancha = courts[0]["id"]
        fecha = (date.today() + timedelta(days=2 + int(run[:5], 16) % 10000)).isoformat()
        details = request(client, "GET", f"/tienda/cancha-detalle/{cancha}", 200,
                          headers=API_KEY, params={"fecha": fecha})
        assert details["stock"] and details["tarifa"] == courts[0]["tarifa"]
        payload = {"cancha_id": cancha, "fecha": fecha, "hora": details["horarios"][0]}
        reservation = request(client, "POST", "/reservas/", 201, headers=headers, json=payload)["reserva"]
        request(client, "POST", "/reservas/", 409, headers=headers, json=payload)
        route = f"/reservas/{reservation['id']}"
        payment = request(client, "POST", route + "/pagar", 202, headers=headers,
                          json={"simulacion_resultado": "forzar_aprobado"})["detalle_pago"]
        for _ in range(120):
            status = client.get(route, headers=headers)
            assert status.status_code == 200, status.text
            if status.json()["estado"] == "CONFIRMADA":
                print("Reserva confirmada por Kafka → 200")
                break
            time.sleep(0.2)
        else:
            raise AssertionError("Reservas no recibió el resultado Kafka.")
        request(client, "POST", "/auth/logout", 200, headers=headers)
        request(client, "GET", "/api/perfil", 401, headers=headers)
        print("Flujo HTTP, pago → Kafka → reserva y revocación verificados.")
        return payment


if __name__ == "__main__":
    main()
