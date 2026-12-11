# Modelo de datos y migraciones

El esquema combina transacciones locales `READ COMMITTED`, PK de aplicación en UUID, instantes UTC en `timestamptz` y columnas `NOT NULL` salvo donde se indica. Es un modelo lógico propuesto para Flyway.

## Base `orders_db`, esquema `orders_app`

| Tabla | Columnas y claves | Integridad |
| --- | --- | --- |
| `orders` | `order_id uuid` PK, `correlation_id uuid`, `status varchar(16)`, `created_at timestamptz` | Solo `CREATED` |
| `order_items` | `order_id uuid` FK a `orders`, `sku varchar(32)`, `quantity integer`, PK (`order_id`, `sku`) | SKU ASCII en mayúsculas, cantidad 1–1000. El caso de uso valida 1–20 líneas y rechaza SKU repetido |
| `outbox_events` | `event_id uuid` PK, `aggregate_id uuid` FK a `orders`, `correlation_id uuid`, `event_type varchar(40)`, `event_version smallint`, `occurred_at timestamptz`, `envelope bytea`, `status varchar(16)`, `attempt_count bigint`, `next_attempt_at timestamptz` nullable, `claim_token uuid` nullable, `lease_until timestamptz` nullable, `last_error_code varchar(64)` nullable, `published_at timestamptz` nullable, `published_topic varchar(255)` nullable, `published_partition integer` nullable, `published_offset bigint` nullable | `UNIQUE (aggregate_id,event_type)` en el MVP. Contrato validado al escribir, sobre de 1–65536 bytes. Contador no negativo. Metadatos de broker no negativos y presentes solo en publicado |

Las líneas y el payload se ordenan por SKU ASCII. Las columnas de envoltura son inmutables después del insert, con permisos de actualización concedidos solo a las columnas del ciclo de vida del relay. No se permiten borrados por los roles de ejecución. Las claves foráneas usan la restricción de borrado predeterminada. El relay no reconstruye el JSON desde las tablas del pedido.

| Estado | Restricciones de nulabilidad en Outbox |
| --- | --- |
| `PENDING` | `next_attempt_at` presente. Token, lease y metadata de publicación ausentes |
| `IN_FLIGHT` | Token y lease presentes. `next_attempt_at` y metadata de publicación ausentes |
| `PUBLISHED` | Hora y posición de publicación presentes. Token, lease y `next_attempt_at` ausentes |
| `BLOCKED` | Código de error presente. Token, lease, fechas de elegibilidad y metadata de publicación ausentes |

Índices parciales en (`next_attempt_at`, `event_id`) para `PENDING` y (`lease_until`, `event_id`) para `IN_FLIGHT`. Los pendientes o vencidos se ordenan por su instante de elegibilidad y luego por `event_id`; este criterio prioriza el más antiguo entre candidatos elegibles no bloqueados. Se usa la hora de PostgreSQL. Esquema conceptual de la reclamación:

```sql
WITH candidate AS (
    SELECT event_id
    FROM orders_app.outbox_events
    WHERE (status = 'PENDING' AND next_attempt_at <= statement_timestamp())
       OR (status = 'IN_FLIGHT' AND lease_until <= statement_timestamp())
    ORDER BY coalesce(next_attempt_at, lease_until), event_id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE orders_app.outbox_events AS event
SET status = 'IN_FLIGHT',
    claim_token = :claim_token,
    lease_until = statement_timestamp() + :lease_duration,
    next_attempt_at = NULL,
    attempt_count = event.attempt_count + 1
FROM candidate
WHERE event.event_id = candidate.event_id
RETURNING event.event_id, event.aggregate_id, event.envelope, event.claim_token;
```

El finalizador pasa del estado `IN_FLIGHT` a `PUBLISHED`, `PENDING` o `BLOCKED` con `WHERE event_id = :event_id AND status = 'IN_FLIGHT' AND claim_token = :claim_token`. La propiedad del intento se transfiere al adquirir un token nuevo. La expiración por sí sola abre la posibilidad de reclamar. Si el intento inicial todavía tiene el token cuando finaliza y la fila aún está `IN_FLIGHT`, su actualización condicional puede ganar la carrera de manera segura.

## Base `inventory_db`, esquema `inventory_app`

| Tabla | Columnas y claves | Integridad |
| --- | --- | --- |
| `inventory_stock` | `sku varchar(32)` PK, `available_units integer`, `updated_at timestamptz` | Unidades no negativas, SKU ASCII en mayúsculas |
| `processed_order_events` | `event_id uuid` PK, `aggregate_id uuid`, `correlation_id uuid`, `envelope jsonb`, `processed_at timestamptz` nullable, `outcome varchar(32)`, `first_topic varchar(255)`, `first_partition integer`, `first_offset bigint` | Posición de primera aplicación válida, resultado y fecha coherentes. La PK garantiza exclusión de dobles efectos por evento |

La fila de deduplicación usa un marcador provisional `PROCESSING` con fecha nula. Su única escritura visible tras commit tiene `processed_at` y un resultado `APPLIED`, `REJECTED_INSUFFICIENT_STOCK` o `REJECTED_UNKNOWN_SKU`. Una restricción verifica la coherencia resultado/fecha. La transacción de aplicación considera error si no actualizó exactamente una fila provisional a resultado final antes de retornar. Cualquier excepción revierte el marcador y los cambios anteriores. El porcentaje y edades de filas por resultado se inspeccionan con consultas read-only.

```sql
INSERT INTO inventory_app.processed_order_events (
    event_id, aggregate_id, correlation_id, envelope, outcome,
    first_topic, first_partition, first_offset
) VALUES (
    :event_id, :aggregate_id, :correlation_id, CAST(:envelope AS jsonb), 'PROCESSING',
    :topic, :partition, :offset
)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id;
```

Tras perder el insert, una sentencia `SELECT` nueva compara la envoltura completa con el registro ya confirmado. La igualdad JSONB ignora espacio y orden de propiedades de objetos. El parser rechaza propiedades repetidas antes de la conversión y el contrato ordena líneas por SKU. Distinta metadata de transporte no altera la comparación. Distintos valores de negocio o de envoltura para el mismo UUID constituyen un incidente. En la rama ganadora se bloquean las filas de stock por SKU ascendente con `FOR UPDATE`, se validan todas las unidades y se aplican los cambios solo para `APPLIED`. La actualización de stock usa parámetros y conserva el invariante de cantidad no negativa. Confirmar el offset queda fuera de esta transacción.

## Flyway, aislamiento y conservación

| Unidad | Ruta propuesta relativa al módulo | Contenido inicial |
| --- | --- | --- |
| `order-service` | `src/main/resources/db/migration/V1__orders_and_outbox.sql` | Tablas, FK, checks e índices Outbox |
| `inventory-service` | `src/main/resources/db/migration/V1__inventory_and_deduplication.sql` | Stock y tabla de deduplicación con checks |
| Fixtures locales y tests | Fuera de migraciones de esquema | Dataset sintético explícito por escenario |

Cada base tiene esquema e historial Flyway propios. El aprovisionamiento crea de forma independiente roles de propietario/migrador y ejecución, con credenciales distintas. Se revocan `CONNECT` y `TEMP` de `PUBLIC` en cada base y se restringe la creación en el esquema público. Los runtime se limitan a DML necesario en su esquema sin DDL y reciben solo acceso a su base. Se hace fallar el arranque por incompatibilidad del esquema y se versionan cambios con migraciones nuevas. Para validar V1 se arranca desde una base vacía y se comprueba un segundo arranque sobre el mismo esquema y datos.

No hay FK entre bases. La relación entre fila de inventario y pedido se reconstruye mediante `aggregate_id`, `event_id` y `correlation_id`. No se programan purgas ni migraciones destructivas en este MVP. La reserva se observa comparando el stock inicial y final junto con el resultado y la posición de la primera aplicación.
