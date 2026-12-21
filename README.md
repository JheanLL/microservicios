# Microservicios

Registro de prácticas de clase sobre microservicios con GoDeporte, FastAPI, SQLite, Docker Compose y Apache Kafka. Usa pagos simulados. El Gateway es la entrada de la interfaz y de la API.

## Arranque local

Desde la raíz del repositorio, con Docker y Compose v2 en ejecución:

```console
docker compose pull kafka-local kafka-2 kafka-3
docker compose build gateway
docker compose up -d --no-build
docker compose ps
```

Los comandos descargan Kafka, construyen la imagen compartida de Python, levantan el laboratorio y muestran su estado. El servicio `setup` configura los topics y genera la clave local de JWT. Abre [GoDeporte local](http://localhost:8000) o [Swagger del Gateway](http://localhost:8000/docs).

Para volver a levantar los contenedores existentes, usa `docker compose up -d --no-build`. Si cambió el código o sus dependencias, vuelve a construir la imagen con `docker compose build gateway` antes de arrancar. `docker compose stop` detiene el laboratorio y conserva los datos.

## Recorrido rápido

1. Registra una cuenta ficticia y entra desde la interfaz local.
2. Elige cancha, fecha y horario. Reserva y pulsa **Simular aprobación**.
3. Pagos persiste el resultado y lo publica en `godeporte-pagos`. Reservas consume el evento y cambia el estado. Notificaciones consume `godeporte-reservas` y registra el aviso.

Consulta [comandos de las prácticas y qué verifica cada uno](PRACTICAS.md).
