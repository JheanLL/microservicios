"""Prueba defensiva de firma, expiración, emisor y audiencia con tokens ficticios."""
import time
from unittest.mock import patch

import jwt
from fastapi.testclient import TestClient

from gateway.gateway import app


def main():
    issuer_key = b"only-local-test-issuer-signing-key-01"
    unrelated_key = b"only-local-test-other-signing-key-02"
    claims = {
        "sub": "demo", "role": "cliente", "name": "Cliente demo", "jti": "fixture",
        "iss": "godeporte-auth", "aud": "godeporte-gateway",
        "iat": int(time.time()) - 10, "exp": int(time.time()) + 60,
    }

    def headers(changes=None, signer=issuer_key):
        token = jwt.encode({**claims, **(changes or {})}, signer, algorithm="HS256")
        return {"Authorization": "Bearer " + token}

    with patch("common.security.key", return_value=issuer_key), TestClient(app) as client:
        cases = [
            ("firma válida", headers(), 200),
            ("firma de otra clave", headers(signer=unrelated_key), 401),
            ("token expirado", headers({"exp": int(time.time()) - 1}), 401),
            ("emisor distinto", headers({"iss": "otro"}), 401),
            ("audiencia distinta", headers({"aud": "otra"}), 401),
        ]
        for description, authorization, expected in cases:
            response = client.get("/api/perfil", headers=authorization)
            assert response.status_code == expected, description
            print(f"{description} → {expected}")
        assert client.post("/canchas/", headers=headers()).status_code == 403
        print("rol cliente en ruta administrativa → 403")
        assert client.post("/auth/logout", headers=headers()).status_code == 200
        assert client.get("/api/perfil", headers=headers()).status_code == 401
        print("sesión cerrada y token revocado → 401")


if __name__ == "__main__":
    main()
