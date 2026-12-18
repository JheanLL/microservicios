FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common/ common/
COPY ms-auth/ ms-auth/
COPY ms-canchas/ ms-canchas/
COPY ms-reservas/ ms-reservas/
COPY ms-pagos/ ms-pagos/
COPY ms-notificaciones/ ms-notificaciones/
COPY gateway/ gateway/
COPY kafka/ kafka/
COPY tests/ tests/
