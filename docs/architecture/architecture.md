# Arquitectura propuesta de PUB-004

`order-service` e `inventory-service` son aplicaciones Java 21 / Spring Boot independientes. Cada una tiene su propio arranque, pool JDBC, transacciones, esquema de aplicación y credenciales. El ejercicio necesita fallar Kafka, detener un relay tras el ACK y reiniciar el consumidor sin revertir un pedido. Dos procesos y dos bases lógicas hacen visibles esas fronteras. Dentro de cada proceso se usan módulos por dominio. El laboratorio carece de frontend.

## Componentes y dependencias

```mermaid
flowchart LR
  Student[Desarrollador] -->|POST y GET| Order
  subgraph Order[order-service]
    Http[API REST] --> UseCase[Pedidos]
    Relay[Relay JDBC]
  end
  UseCase -->|transacción local| Orders[(orders_db)]
  Relay -->|reclamar y finalizar| Orders
  Relay -->|OrderCreated| Kafka[(Kafka)]
  Kafka -->|entrega y offset| Listener
  subgraph Inventory[inventory-service]
    Listener[Listener Kafka] --> Reservation[Reservas]
  end
  Reservation -->|deduplicación y efecto| Stock[(inventory_db)]
```

Los controladores delegan en casos de uso. Los adaptadores JDBC ejecutan SQL parametrizado. Los adaptadores Kafka publican o consumen el contrato versionado en el límite de cada aplicación. El inventario consume datos del evento. Ambos servicios comparten el contrato como documento y fixture, con modelos Java independientes. No hay llamadas sincrónicas entre los servicios ni escrituras cruzadas.

| Componente | Responsabilidad | Dependencias |
| --- | --- | --- |
| Pedidos | Validar entrada, crear y consultar pedidos | JDBC de pedidos, reloj, generador de UUID |
| Outbox | Guardar el evento inmutable junto al pedido | Misma transacción JDBC de pedidos |
| Relay | Reclamar, publicar, observar ACK y actualizar el intento | JDBC de pedidos, Kafka, reloj de base |
| Listener | Validar entrada y confirmar offsets una vez resuelta | Kafka y puerto del caso de uso de inventario |
| Reservas | Deduplicar, bloquear stock y registrar resultado | JDBC de inventario |

## Pedidos y límite HTTP

El [contrato OpenAPI](contracts/orders.openapi.json) versiona `POST /api/v1/orders` y `GET /api/v1/orders/{orderId}`. Un pedido contiene 1–20 líneas con SKU sintético distinto y cantidad entera 1–1000. `CREATED` es el único estado del pedido en este MVP. Describe el commit de pedidos. Los estados de publicación y reserva se consultan como evidencia local del ejercicio.

En el primer `POST`, el servidor asigna `orderId` y `eventId` UUID distintos. Acepta un `X-Correlation-Id` UUID o genera uno, y replica ese valor en la respuesta, el pedido, el evento y la observabilidad. `eventId` identifica una ocurrencia y se mantiene inalterado durante las republicaciones. `GET` ofrece la representación persistida y su correlación original. El contrato no incorpora un mecanismo de idempotencia HTTP. Si el cliente pierde la respuesta, un nuevo `POST` puede crear otro pedido. Para el escenario Outbox se reintenta la publicación del evento persistido.

La API local se vincula a loopback y exige la autoridad literal `127.0.0.1:38081` o el mismo host con el puerto local configurado. Rechaza toda cabecera `Origin` y `Host` ausente, ambiguo o no permitido con `403`. CORS está deshabilitado y `Forwarded` y `X-Forwarded-*` no se usan para confianza ni enrutamiento. El POST admite `application/json` (parámetro UTF-8 opcional), rechaza otros tipos con `415` y acota el cuerpo a 16 KiB incluso sin `Content-Length` (`413`). El parser rechaza campos duplicados y evita adjuntar contenido de la solicitud en errores.

Una transacción JDBC inserta pedido, líneas y el evento completo inmutable. El controlador devuelve `201` con `Location` después del commit, incluso si Kafka está inaccesible. Ante un fallo antes del commit, el rollback confirmado revierte todas las filas. Si se pierde la respuesta del COMMIT, PostgreSQL puede haber persistido todas las filas o ninguna. Sin confirmación del commit, la API responde 503 con ORDER_COMMIT_UNKNOWN si todavía puede responder. No se reenvía automáticamente el POST. El operador correlaciona con el UUID registrado y consulta la base al recuperar la conexión. Un nuevo POST puede crear un segundo pedido. La API no consulta Kafka en el camino de creación. El esquema y las restricciones están en el [modelo de datos](data-model.md).

## Polling Publisher

El relay Spring JDBC realiza un intento activo por trabajador y una fila reclamada por intento. Con más instancias, `FOR UPDATE SKIP LOCKED` distribuye candidatos sin esperar filas ya bloqueadas. El bloqueo dura una transacción breve de reclamación. La publicación y espera de ACK ocurren después del commit de esa transacción. Una segunda transacción registra el resultado usando `event_id`, `status=IN_FLIGHT` y `claim_token` como condición de actualización. Un resultado de cero filas indica intento obsoleto y se registra sin tocar el nuevo intento.

| Estado | Transición | Evidencia |
| --- | --- | --- |
| `PENDING` | Se crea con `next_attempt_at` inmediato, o se restaura tras error transitorio o ambiguo | Conteo y edad de vencidos |
| `IN_FLIGHT` | Se asignan token UUID nuevo y `lease_until` al reclamar. Caducado, otro intento puede reclamarlo | Identidad de evento, intento y vencimiento |
| `PUBLISHED` | El token sigue siendo del intento y el futuro Kafka terminó con `RecordMetadata` de ACK antes de la escritura SQL | Hora, topic, partición y offset persistidos |
| `BLOCKED` | Error inequívocamente permanente de datos o configuración. Se preservan fila y motivo clasificable | Alerta y runbook de corrección |

Parámetros iniciales del laboratorio, ajustables para tests: sondeo 500 ms, `max.block.ms=5000`, `request.timeout.ms=5000`, `delivery.timeout.ms=15000`, espera superior al delivery timeout y lease 45 s medido en PostgreSQL. El lease debe cubrir el bloqueo máximo antes de retornar el futuro, la espera máxima del futuro y el margen de control. Con pausas superiores a ese margen la reclamación puede solaparse con un intento antiguo. El token cerca PostgreSQL. Kafka puede aceptar ambos envíos, por lo que inventario deduplica.

`acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5` y `retries` positivo permiten los reintentos internos del productor compatibles con idempotencia; `delivery.timeout.ms` acota esa ventana. `acks=all` en la topología de un broker confirma al único miembro en sincronía. Cada republicación solicitada por el relay constituye un nuevo envío de aplicación, aunque conserve bytes, la key y `eventId`. El broker puede asignarle otro offset. [Configuración del productor Apache Kafka](https://kafka.apache.org/41/configuration/producer-configs/)

Timeout de metadatos, pérdida de conexión y vencimiento de la espera se tratan como transitorios o ambiguos. El broker pudo anexar el registro antes de perderse la respuesta. Se preserva el evento y vuelve a `PENDING` con backoff exponencial desde 500 ms, acotado a 30 s y con jitter configurable. Frente a indisponibilidad transitoria no hay límite terminal de intentos. Ante autorización denegada, tamaño inválido o contrato local inválido, se registra un código saneado y queda `BLOCKED` hasta corregir el origen, comprobar la elegibilidad y reactivar de manera auditada con el mismo `eventId`. Una recuperación que requiere alterar los bytes del evento se documenta como incidente para decisión humana, conservando la fila original.

Si el proceso cae después de reclamar, la caducidad permite reintentar. Si cae tras el ACK y antes de confirmar `PUBLISHED`, el broker puede tener el evento y el estado sigue recuperable. El nuevo intento puede producir otra posición para el mismo evento. Si se desconoce el resultado de la finalización DB, el siguiente sondeo lee el estado duradero y actúa según corresponda.

Se evaluó conservar `FOR UPDATE SKIP LOCKED` durante el envío. Evita el lease, pero retiene conexión, transacción y bloqueo durante I/O y una caída de Kafka, además de mantener la ventana ACK/commit. Un lease obtenido sin omitir bloqueos concurrentes puede provocar esperas y reintentos SQL evitables. CDC con Debezium reduce sondeos, pero agrega Kafka Connect, replicación lógica, slots y operación de conectores. El relay JDBC facilita detenerse en la frontera ACK/commit con el menor conjunto de componentes del laboratorio. [PostgreSQL SELECT](https://www.postgresql.org/docs/16/sql-select.html) · [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)

## Inventario y offset

Cada SKU mantiene unidades disponibles. Una reserva válida reduce todas las cantidades pedidas. El caso de uso bloquea los SKU existentes en orden ascendente y valida toda la lista antes de alterar una fila. Si falta un SKU, persistirá `REJECTED_UNKNOWN_SKU`; si están todos pero faltan unidades, `REJECTED_INSUFFICIENT_STOCK`. Estos resultados son decisiones de negocio locales y terminales para ese `eventId`. El flujo usa fixtures sintéticos y no añade reposición automática, compensación o callback de estado al pedido.

En una transacción `READ COMMITTED`, se intenta insertar `event_id` con `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id`. El ganador procesa stock y finaliza el resultado antes del commit. Un duplicado perdedor consulta la fila mediante una nueva sentencia para observar el commit del ganador. Si los valores de la envoltura JSONB son equivalentes, resuelve sin repetir stock; si difieren, registra colisión de identidad y revierte sin confirmar offset. Si el ganador revierte, el otro intento puede ganar el índice y aplicar el efecto. Los cambios de stock y el resultado de deduplicación se revierten juntos ante fallo antes del commit. [Aislamiento transaccional PostgreSQL](https://www.postgresql.org/docs/16/transaction-iso.html)

Spring Kafka usa listener por registro con acceso al `Consumer`, consumo serial por partición, `enable.auto.commit=false`, `AckMode.MANUAL`, `asyncAcks=false`, `max.poll.records=1` y `auto.offset.reset=earliest` cuando el grupo carece de posición válida para la partición (véase retención). El listener llama al caso de uso transaccional y, solo cuando retorna con commit confirmado, llama a `consumer.commitSync` en el hilo consumidor con un mapa que contiene únicamente la partición, el offset del registro más uno y su leader epoch si existe. El timeout de la llamada es 3 s. Aplica también a rechazo de negocio persistido y duplicado equivalente. El contenedor no recibe `acknowledge()`, no recupera por salto ni confirma offsets al detenerse. Se evita el tratamiento diferido de commits de framework durante rebalances. El presupuesto de procesamiento y reintentos se define a continuación. [Spring Kafka Message Listener Containers](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html) · [KafkaConsumer](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

Fallo transitorio de inventario con rollback confirmado: reintentar la transacción del mismo registro dentro del presupuesto, sin procesar registros posteriores. Al agotar intentos, detener el contenedor de escucha sin confirmar el registro. Si la respuesta al COMMIT JDBC se pierde o no es posible confirmar el rollback, el resultado es indeterminado. Descartar la conexión dañada, detener la escucha sin commitSync y recuperar desde la posición confirmada mediante una nueva conexión. Si el commit JDBC persistió, la deduplicación resuelve la reentrega sin otro efecto. Si se revirtió, la reentrega procesa el evento. El error JDBC por sí solo no demuestra rollback. Fallo de confirmación del offset tras commit: dejar fallar el listener y detener el contenedor de inmediato sin confirmar offsets posteriores. El runbook verifica el offset persistido en el grupo Kafka y reinicia el listener desde ese punto. Un rebalance puede invalidar el commit de offset. El nuevo dueño empieza desde la posición confirmada y la deduplicación absorbe la reentrega. Si el commit de offset quedó confirmado antes de perderse su respuesta, se retomará en la posición siguiente y el efecto ya está persistido.

Para JSON ilegible, versión desconocida, key inconsistente, colisión de `eventId` y otros errores permanentes, consumir value como bytes, validar antes del caso de uso e interrumpir la escucha sin commit de ese registro, sin mecanismo automático que dé por recuperado un registro (sin publicación DLT ni salto). El runbook identifica topic/partición/offset e incidente, corrige el parser o la configuración y reinicia desde el offset confirmado. Si el registro es irreparable para el contrato, la partición permanece interferida hasta una decisión humana específica. Este fail-stop prioriza la visibilidad del error y puede detener otras particiones del mismo contenedor de escucha.

### Presupuesto del consumidor

| Capa | Límite inicial |
| --- | --- |
| Pool JDBC | 1 s por intento para obtener conexión. Fallar si el pool no entrega una utilizable en ese plazo. |
| Bloqueos PostgreSQL | lock_timeout local de 500 ms por adquisición, menor que statement_timeout. |
| Sentencia PostgreSQL | statement_timeout local de 1,5 s por sentencia, y aplicar con Spring JDBC el plazo restante de la transacción cuando sea más restrictivo. |
| Transacción JDBC | Objetivo de 4 s desde la adquisición. Timeout Spring de 4 s, deadline monotónico incluyendo verificación antes del commit y entre pasos; lanzar excepción y revertir si el presupuesto vence antes de iniciar COMMIT. PostgreSQL 16 no tiene un límite global equivalente para toda la transacción. pgJDBC socketTimeout de 5 s como límite de lectura individual para cortes de red y terminación. |
| Reintentos | Hasta tres intentos en total, con esperas de 200 y 500 ms únicamente tras un transitorio con rollback confirmado y con presupuesto restante. No dormir dentro de una transacción. |
| Offset Kafka | commitSync con Duration de 3 s, únicamente después de obtener un resultado duradero. No reintentar localmente un commit de offset incierto. |
| Poll | max.poll.interval.ms=60000, max.poll.records=1. Presupuesto objetivo del registro de 40 s desde la entrega hasta regresar al poll o detenerse; no iniciar un nuevo intento si no quedan al menos 10 s para su fase JDBC y 3 s reservados para el offset. |

Dimensión conservadora para la configuración inicial: 3 × (1 s de adquisición + 4 s de trabajo + 5 s de margen para una lectura o terminación JDBC) + 0,7 s de backoff + 3 s para Kafka = 33,7 s. Quedan aproximadamente 6 s para validación y coordinación dentro del objetivo de 40 s y 20 s adicionales hasta el intervalo de poll. El socketTimeout se cuenta como margen de planificación, no como cota agregada para varias operaciones de red. Los límites de sentencia y del gestor de transacciones no interrumpen por sí solos cada operación JDBC ni un COMMIT ya iniciado. Si vence el objetivo sin offset confirmado, detener al recuperar el control, sin buscar posiciones posteriores. Medir tiempo de adquisición, bloqueo, TX, commitSync y brecha entre polls. Pausas de JVM, latencias de red y rebalances aún pueden ocurrir. [Parámetros PostgreSQL 16](https://www.postgresql.org/docs/16/runtime-config-client.html) · [pgJDBC](https://jdbc.postgresql.org/documentation/use/) · [Consumer configs Kafka 4.1](https://kafka.apache.org/41/configuration/consumer-configs/)

## Mensajería, orden y retención

Contrato [OrderCreated v1](contracts/order-created-v1.schema.json), con [ejemplo](contracts/order-created-v1.example.json). Topic `orders.created.v1`, 3 particiones precreadas, replicación 1 local, `cleanup.policy=delete`, `retention.ms=-1` y `retention.bytes=-1`. Sin vencimiento automático del topic ni compactación en el MVP. Grupo `inventory-orders-v1`. La key es el UUID canónico textual de `aggregateId`, que coincide con el `orderId`. Timestamp de negocio `occurredAt` UTC fijado en la transacción de pedidos. El relay reutiliza los bytes UTF-8 persistidos, selecciona topic explícito y delega la partición al particionador Kafka. El consumidor exige key coherente con el sobre. La metadata de entrega y los headers de transporte quedan fuera del payload y de la deduplicación.

`eventType=OrderCreated` y `eventVersion=1` identifican el esquema. La v1 acepta únicamente las propiedades definidas. Cambios incompatibles o ampliaciones del contrato viajan en v2 con nuevo topic y consumidor explícito. Las futuras migraciones requieren plan de despliegue y pruebas de convivencia. No se hace dual publish en el MVP. El `eventId` representa la misma ocurrencia y nunca se reutiliza para otro contenido dentro del mismo contrato.

| Orden | Alcance |
| --- | --- |
| Creación | Momento y commit locales, las transacciones concurrentes carecen de un contador global de negocio |
| Publicación | La disponibilidad, los leases y el backoff pueden alterar la secuencia respecto a la creación |
| Log | Posiciones ordenadas dentro de cada partición. El mismo agregado usa la misma key mientras se mantiene el particionado |
| Aplicación | Secuencial por partición. Entre particiones puede confirmarse B antes que A, aunque A se creó antes |

| Estado conservado | Horizonte y pérdida |
| --- | --- |
| Registros del topic Kafka | retention.ms y retention.bytes en -1. Sin expiración automática del topic del MVP. Un volumen perdido o un log truncado puede eliminar posiciones. |
| Offsets del grupo | offsets.retention.minutes=10080 (siete días) con comprobación cada 600000 ms. Para el grupo suscrito, el plazo puede empezar al quedarse sin miembros, o correr desde el último commit de una partición si el grupo deja de estar suscrito al topic. Esta expiración de metadata del grupo es independiente del dato del topic y no es un instante exacto. |
| Outbox | Sin purga en el MVP. PENDING, IN_FLIGHT y BLOCKED se conservan para recuperación y diagnóstico. |
| Marcadores de deduplicación | Sin purga en el MVP. Protegen únicamente identidades cuyo marcador y efecto durable tienen continuidad. |

Si el offset confirmado no existe o queda fuera del rango válido, earliest retoma desde la primera posición aún disponible en esa partición, que puede ser mayor que cero. Con un offset válido se usa ese offset. No se recuperan registros anteriores al inicio disponible. En un reinicio controlado, con los miembros detenidos, consultar con Admin el offset del grupo y los límites de log por partición. Registrar ausencia o posición fuera del rango, comparar con la última posición observada y con la continuidad de los marcadores, y capturar la primera posición entregada al reanudar. Ante un grupo preexistente sin estado fiable, mantener el consumo detenido hasta reconciliar los marcadores y el inventario. Si son consistentes, reanudar el mismo grupo con earliest y comprobar que las copias se absorben y los nuevos offsets avanzan tras los commits locales. Si falta parte del log o no se puede comprobar continuidad, conservar evidencia y escalar, sin cambiar offsets manualmente ni reconstituir stock automáticamente. [Retención del coordinador Kafka](https://kafka.apache.org/41/generated/kafka_config.html#offsets.retention.minutes) · [Política de reset Kafka](https://kafka.apache.org/41/configuration/consumer-configs/#auto.offset.reset)

El laboratorio no programa eliminación automática en el topic, Outbox ni deduplicación. En una configuración futura con retención Kafka finita, el broker puede eliminar segmentos. El plazo configurado opera sobre segmentos y no equivale a una fecha de expiración exacta para cada registro. La protección ante replay dura mientras se conserve la fila correspondiente y haya continuidad al restaurar los datos. Los replays desde Kafka requieren que siga accesible la posición. Registrar conteos de Outbox por estado, pendientes más antiguos, filas de deduplicación y lag por partición. No purgar pendientes ni bloqueados. Si en otra etapa se aprobara una retención de publicados, se basaría en un horizonte explícito de diagnóstico y replay, conservando las filas de deduplicación necesarias. Una restauración incompleta puede abrir duplicados incluso dentro de la ventana temporal.

## Secuencias

```mermaid
sequenceDiagram
  actor D as Desarrollador
  participant O as Pedidos
  participant P as PostgreSQL pedidos
  participant R as Relay
  participant K as Kafka
  participant I as Inventario
  participant S as PostgreSQL inventario
  D->>O: Crear pedido
  O->>P: Insertar pedido y evento Outbox
  P-->>O: Commit local
  O-->>D: 201 y Location
  R->>P: Reclamar evento y confirmar lease
  R->>K: Publicar el evento
  K-->>R: ACK y posición
  R->>P: Confirmar PUBLISHED con el token
  K->>I: Entregar registro
  I->>S: Deduplicación y reserva
  S-->>I: Commit local
  I->>K: Confirmar offset siguiente
```

```mermaid
sequenceDiagram
  participant R as Relay
  participant P as PostgreSQL pedidos
  participant K as Kafka
  participant I as Inventario
  participant S as PostgreSQL inventario
  R->>K: Publicar eventId X
  K-->>R: ACK en posición N
  Note over R,P: Caída antes de confirmar PUBLISHED
  R->>P: Reclamar el lease vencido
  R->>K: Republicar eventId X
  K-->>R: ACK en posición posterior
  R->>P: Confirmar PUBLISHED
  K->>I: Entregar primera posición
  I->>S: Confirmar efecto único de X
  I->>K: Intentar confirmar offset
  Note over I,K: Si la confirmación no se guarda, reiniciar desde el offset confirmado
  K->>I: Reentregar la misma posición
  I->>S: Identificar duplicado de X
  I->>K: Confirmar offset tras resolución
  K->>I: Entregar publicación posterior de X
  I->>S: Identificar duplicado de X
  I->>K: Confirmar offset tras resolución
```

La entrega puede repetirse incluso si cada transacción de PostgreSQL se confirma una sola vez. El ejemplo garantiza atomicidad dentro de cada base y un efecto de inventario por `eventId` mientras dure la deduplicación. La recuperación y el procesamiento oportuno determinan la consistencia eventual. El alcance excluye Exactly Once distribuido y orden global.
