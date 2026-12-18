import os
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from uuid import uuid4

import jwt

ISSUER = "godeporte-auth"
AUDIENCE = "godeporte-gateway"


@lru_cache
def key():
    return Path(os.environ["JWT_KEY_PATH"]).read_bytes()


def issue(user):
    now = datetime.now(timezone.utc)
    return jwt.encode({
        "sub": str(user["usuario_id"]),
        "name": user["nombre"],
        "role": user["role"],
        "iss": ISSUER,
        "aud": AUDIENCE,
        "iat": now,
        "exp": now + timedelta(hours=1),
        "jti": uuid4().hex,
    }, key(), algorithm="HS256")


def verify(token):
    return jwt.decode(token, key(), algorithms=["HS256"], issuer=ISSUER, audience=AUDIENCE,
                      options={"require": ["sub", "role", "iat", "exp", "jti", "iss", "aud"]})
