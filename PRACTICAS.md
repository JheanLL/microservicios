# Prácticas del curso en GoDeporte

Ejecuta los comandos desde la raíz después de iniciar el laboratorio. Los topics de negocio son `godeporte-pagos` y `godeporte-reservas`. La retención de un minuto se aplica a `godeporte-pagos` en el laboratorio. Las demás prácticas usan los topics indicados en la tabla.

## Kafka

| Punto | Comando o procedimiento | Resultado esperado |
| --- | --- | --- |
| 1. Tres brokers | `docker compose ps` y `docker compose exec -T kafka-local /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092` | Aparecen los brokers 1, 2 y 3. |
| 2. Topic y claves | `bash scripts/lab.sh kafka cluster` y `bash scripts/lab.sh kafka claves` | `pedidos` tiene 3 particiones y RF 2. Las diez claves se publican. Repetir `pedido-1` conserva su partición y aumenta su offset. |
| 3. Grupos y rebalance | `bash scripts/lab.sh kafka claves` y `bash scripts/lab.sh kafka grupos` | El grupo `billing` se reparte las particiones con dos consumidores y luego con tres. |
| 4. Elección de líder | `bash scripts/lab.sh failover` | Se confirma un mensaje con `acks=all`, se detiene al líder, aparece un nuevo líder y, tras reincorporar el broker y recuperar el ISR, se comprueba que el mensaje sigue visible. Mientras queden menos de dos ISR en esa partición, las escrituras con `acks=all` pueden fallar. |
| 5. Retención | `bash scripts/lab.sh retencion` | El Gateway simula un pago y se confirma la reserva. El comando muestra `godeporte-pagos` con `retention.ms=60000`, la transacción y el offset del evento. El contador sigue el primer offset disponible hasta que el evento queda fuera del rango de lectura. |
| 6. Compactación | `bash scripts/lab.sh kafka compactacion` | Tras producir `free` y `pro` para la misma clave, el consumidor observa solo `pro`. |
| 7. Commit manual | `bash scripts/lab.sh commit-manual` | El proceso se corta antes del commit y el mismo offset reaparece. SQLite deduplica el efecto y luego se confirma el lote. |
| 8. Idempotencia | `bash scripts/lab.sh reintentos` | Se pausa brevemente al líder. El productor con `enable.idempotence=true`, `retries=5` y `delivery.timeout.ms=9000` intenta recuperar la entrega. La clave de la prueba aparece una sola vez. |
| 9. Transacciones | `bash scripts/lab.sh kafka transacciones` | La salida de `pedidos-procesados` y el offset de entrada se confirman juntos. Con fallo simulado y abort, el consumidor `read_committed` ve cero resultados y el offset queda sin confirmar. |
| 10. Dimensionamiento | `ceil(50 000 / 10 000) = 5` | Cinco particiones son el mínimo teórico con carga repartida uniformemente. Las tres de `pedidos` se conservan para los ejercicios. |

Para ver el lag después del punto 3:

```bash
docker compose exec -T kafka-local /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group billing
```

El punto 7 demuestra **at-least-once**. Kafka puede volver a entregar un mensaje tras una caída, de modo que la prueba identifica cada efecto por topic, partición y offset. En el punto 9 leer con `read_committed` excluye resultados de transacciones abortadas.

## API Gateway

La práctica se realiza en GoDeporte con estas equivalencias:

| PDF | GoDeporte |
| --- | --- |
| Catálogo en 5001, `GET /libros` | `ms-canchas:5001`, `GET /canchas/`, tres canchas iniciales con ID, nombre y tarifa |
| Inventario en 5002, `GET /stock/{id}` | `ms-reservas:5002`, `GET /reservas/disponibilidad/{id}`, cantidad y horarios libres |
| Enrutamiento en 8000 | Gateway `GET /tienda/canchas` |
| Composición paralela | Gateway `GET /tienda/cancha-detalle/{id}` |
| Inventario caído | Reservas detenidas, respuesta 200 con los datos de la cancha y `stock: "No disponible temporalmente"` |

```bash
curl -i http://localhost:8000/tienda/canchas
curl -i -H 'X-API-KEY: clave2026' http://localhost:8000/tienda/canchas
curl -i -H 'X-API-KEY: clave2026' http://localhost:8000/tienda/cancha-detalle/1
bash scripts/lab.sh degradacion
```

Los comandos deben devolver 403, 200, 200 y 200 respectivamente. El último detiene y reinicia Reservas. Los demás servicios se alcanzan a través de rutas explícitas del Gateway. Ejecuta el siguiente comando para verificar el flujo completo hasta el evento de pago.

```bash
bash scripts/lab.sh probar
```

## JWT

`ms-auth` emite el JWT al validar una cuenta registrada. El Gateway valida firma HS256, expiración, emisor, audiencia y rol. `POST /canchas/` es la acción administrativa usada para demostrar el 403. `POST /auth/logout` revoca el `jti` en memoria hasta que expire el token o se reinicie el Gateway.

1. En [Swagger](http://localhost:8000/docs), registra una cuenta ficticia con `POST /auth/registro` e inicia sesión con `POST /auth/login`. Usa el `access_token` como Bearer. Para ver los estados sin mostrar tokens o contraseñas, ejecuta la prueba de abajo.
2. La prueba comprueba perfil 200, falta de permisos 403 y rechazo 401 por firma incorrecta, expiración, emisor o audiencia distintos. La comprobación de firma usa un token ficticio firmado con otra clave para cubrir el requisito de rechazo de integridad.
3. La prueba registra el cierre de sesión y comprueba que el token revocado recibe 401.

```bash
docker compose exec -T gateway python -m tests.seguridad
docker compose exec -T gateway python -m tests.integracion
```
