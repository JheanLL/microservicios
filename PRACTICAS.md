# Prácticas del curso en GoDeporte

Ejecuta los comandos desde la raíz después de iniciar el laboratorio. Los topics de negocio son `godeporte-pagos` y `godeporte-reservas`. La retención de un minuto se aplica a `godeporte-pagos` en el laboratorio. Las demás prácticas usan los topics indicados en la tabla.

## Kafka

| Punto | Comando o procedimiento | Resultado esperado |
| --- | --- | --- |
| 1. Tres brokers | `docker compose ps` y `docker compose exec -T kafka-local /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092` | Aparecen los brokers 1, 2 y 3. |
| 2. Topic y claves | `docker compose exec -T gateway python -m kafka.practica cluster` y `docker compose exec -T gateway python -m kafka.practica claves` | `pedidos` tiene 3 particiones y RF 2. Las diez claves se publican. Repetir `pedido-1` conserva su partición y aumenta su offset. |
| 3. Grupos y rebalance | `docker compose exec -T gateway python -m kafka.practica claves` y `docker compose exec -T gateway python -m kafka.practica grupos` | El grupo `billing` se reparte las particiones con dos consumidores y luego con tres. |
| 4. Elección de líder | [Elección de líder](#elección-de-líder) | Se confirma un mensaje con `acks=all`, se detiene al líder, aparece un nuevo líder y, tras reincorporar el broker y recuperar el ISR, se comprueba que el mensaje sigue visible. Mientras queden menos de dos ISR en esa partición, las escrituras con `acks=all` pueden fallar. |
| 5. Retención | `docker compose exec -T gateway python -m kafka.practica retencion` | El Gateway simula un pago y se confirma la reserva. El comando muestra `godeporte-pagos` con `retention.ms=60000`, la transacción y el offset del evento. El contador sigue el primer offset disponible hasta que el evento queda fuera del rango de lectura. |
| 6. Compactación | `docker compose exec -T gateway python -m kafka.practica compactacion` | Tras producir `free` y `pro` para la misma clave, el consumidor observa solo `pro`. |
| 7. Commit manual | [Commit manual](#commit-manual) | El proceso se corta antes del commit y el mismo offset reaparece. SQLite deduplica el efecto y luego se confirma el lote. |
| 8. Idempotencia | [Reintentos](#reintentos-del-productor) | Se pausa brevemente al líder. El productor con `enable.idempotence=true`, `retries=5` y `delivery.timeout.ms=9000` intenta recuperar la entrega. La clave de la prueba aparece una sola vez. |
| 9. Transacciones | `docker compose exec -T gateway python -m kafka.practica transacciones` | La salida de `pedidos-procesados` y el offset de entrada se confirman juntos. Con fallo simulado y abort, el consumidor `read_committed` ve cero resultados y el offset queda sin confirmar. |
| 10. Dimensionamiento | `ceil(50 000 / 10 000) = 5` | Cinco particiones son el mínimo teórico con carga repartida uniformemente. Las tres de `pedidos` se conservan para los ejercicios. |

Para ver el lag después del punto 3:

```console
docker compose exec -T kafka-local /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group billing
```

El punto 7 demuestra **at-least-once**. Kafka puede volver a entregar un mensaje tras una caída, de modo que la prueba identifica cada efecto por topic, partición y offset. En el punto 9 leer con `read_committed` excluye resultados de transacciones abortadas.

### Elección de líder

Ejecuta `docker compose exec -T gateway python -m kafka.practica cluster` para identificar al líder de la partición 0 de `pedidos`. El broker 1 es `kafka-local`, el 2 es `kafka-2` y el 3 es `kafka-3`. Este ejemplo usa el broker 1. Sustituye su nombre y número si tu líder es otro.

```console
docker compose exec -T gateway python -m kafka.practica failover pedido-failover
docker compose kill kafka-local
docker compose exec -T gateway python -m kafka.practica esperar-lider 1
docker compose start kafka-local
docker compose exec -T gateway python -m kafka.practica esperar-isr
docker compose exec -T gateway python -m kafka.practica contar pedido-failover 1
```

Usa una clave nueva en cada repetición. Los comandos publican un mensaje, provocan la elección de líder, reincorporan al broker y verifican que queda una copia visible del mensaje.

### Commit manual

Usa el mismo valor de `LAB_RUN` en las dos llamadas. El primer comando termina intencionalmente con código 23 tras guardar el efecto y antes del commit del offset. El segundo consume de nuevo y confirma el offset sin duplicar el efecto. Usa un valor nuevo al repetir.

```console
docker compose exec -T -e LAB_RUN=commit-clase gateway python -m kafka.practica crash
docker compose exec -T -e LAB_RUN=commit-clase gateway python -m kafka.practica commit-manual
```

### Reintentos del productor

Identifica al líder de la partición 0 como en la prueba de elección. En una terminal ejecuta el productor con una clave nueva:

```console
docker compose exec -T -e LAB_KAFKA_DEBUG=1 gateway python -m kafka.practica reintento pedido-reintento
```

En una segunda terminal, pausa al líder apenas aparezca `Productor listo para la pausa del líder`. Tras unos cinco segundos, reanúdalo. El ejemplo usa el broker 1. Espera el resultado del productor antes de ejecutar el conteo.

```console
docker compose pause kafka-local
docker compose unpause kafka-local
docker compose exec -T gateway python -m kafka.practica contar pedido-reintento 1
```

## API Gateway

La práctica se realiza en GoDeporte con estas equivalencias:

| PDF | GoDeporte |
| --- | --- |
| Catálogo en 5001, `GET /libros` | `ms-canchas:5001`, `GET /canchas/`, tres canchas iniciales con ID, nombre y tarifa |
| Inventario en 5002, `GET /stock/{id}` | `ms-reservas:5002`, `GET /reservas/disponibilidad/{id}`, cantidad y horarios libres |
| Enrutamiento en 8000 | Gateway `GET /tienda/canchas` |
| Composición paralela | Gateway `GET /tienda/cancha-detalle/{id}` |
| Inventario caído | Reservas detenidas, respuesta 200 con los datos de la cancha y `stock: "No disponible temporalmente"` |

```console
curl -i http://localhost:8000/tienda/canchas
curl -i -H 'X-API-KEY: clave2026' http://localhost:8000/tienda/canchas
curl -i -H 'X-API-KEY: clave2026' http://localhost:8000/tienda/cancha-detalle/1
```

Los tres comandos devuelven 403, 200 y 200. Para comprobar la respuesta degradada, detén Reservas, repite el detalle y vuelve a iniciar el servicio:

```console
docker compose stop ms-reservas
curl -i -H 'X-API-KEY: clave2026' http://localhost:8000/tienda/cancha-detalle/1
docker compose start ms-reservas
```

El detalle devuelve HTTP 200 con los datos de la cancha y `stock: "No disponible temporalmente"`. Ejecuta `docker compose exec -T gateway python -m tests.integracion` para verificar el flujo completo de login, reserva y pago.

## JWT

`ms-auth` emite el JWT al validar una cuenta registrada. El Gateway valida firma HS256, expiración, emisor, audiencia y rol. `POST /canchas/` es la acción administrativa usada para demostrar el 403. `POST /auth/logout` revoca el `jti` en memoria hasta que expire el token o se reinicie el Gateway.

1. En [Swagger](http://localhost:8000/docs), registra una cuenta ficticia con `POST /auth/registro` e inicia sesión con `POST /auth/login`. Usa el `access_token` como Bearer. Para ver los estados sin mostrar tokens o contraseñas, ejecuta la prueba de abajo.
2. La prueba comprueba perfil 200, falta de permisos 403 y rechazo 401 por firma incorrecta, expiración, emisor o audiencia distintos. La comprobación de firma usa un token ficticio firmado con otra clave para cubrir el requisito de rechazo de integridad.
3. La prueba registra el cierre de sesión y comprueba que el token revocado recibe 401.

```console
docker compose exec -T gateway python -m tests.seguridad
docker compose exec -T gateway python -m tests.integracion
```
