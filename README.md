# Microservicios

Registro de prácticas de clase sobre microservicios con GoDeporte, FastAPI, SQLite, Docker Compose y Apache Kafka. Usa pagos simulados. El Gateway es la entrada de la interfaz y de la API.

## Primer arranque

Instala Docker con Compose v2 y arranca el motor. Con Internet, ejecuta desde la raíz:

```bash
bash scripts/lab.sh preparar
```

Abre [GoDeporte local](http://localhost:8000) o [Swagger del Gateway](http://localhost:8000/docs). El primer comando descarga Kafka, construye una sola imagen Python y crea los topics y la clave JWT local. Las bases, la clave y los datos de Kafka se guardan en volúmenes de Docker.

## Arranques siguientes

```bash
bash scripts/lab.sh iniciar
bash scripts/lab.sh probar
bash scripts/lab.sh parar
```

`iniciar` reutiliza imágenes y volúmenes, sin construir ni descargar. Vuelve a ejecutar `preparar` cuando cambien las dependencias o quieras incorporar código nuevo a las imágenes. Solo el Gateway publica un puerto al host, limitado a localhost. Los brokers y las API de los servicios se consultan desde Compose.

## Recorrido rápido

1. Registra una cuenta ficticia y entra desde la interfaz local.
2. Elige cancha, fecha y horario. Reserva y pulsa **Simular aprobación**.
3. Pagos persiste el resultado y lo publica en `godeporte-pagos`. Reservas consume el evento y cambia el estado. Notificaciones consume `godeporte-reservas` y registra el aviso.
4. Ejecuta `bash scripts/lab.sh probar` para verificar la API Key, el JWT y el flujo de reserva.

- [Prácticas del curso y equivalencias](PRACTICAS.md)
