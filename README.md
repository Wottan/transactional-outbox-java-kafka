# transactional-outbox-java-kafka

Laboratorio público y reproducible de Ivan Suchan para estudiar el patrón Transactional Outbox, la entrega al menos una vez, la deduplicación y la consistencia eventual entre servicios. Los nombres del código y los contratos están en inglés; esta guía está en español. Licencia MIT, ver [LICENSE](LICENSE).

## Problema y garantías

Una transacción de PostgreSQL no puede confirmar atómicamente una escritura en Kafka. Si una aplicación escribe el pedido y luego publica directamente, una caída entre ambos pasos puede dejar datos inconsistentes. `order-service` guarda el pedido y el evento Outbox en una sola transacción local. Un relay independiente lee la Outbox, publica a Kafka y solo después del ACK del broker registra la posición de publicación.

La publicación es **at-least-once**: si el broker acepta un evento y el relay cae antes de guardar el ACK en PostgreSQL, el relay puede publicarlo otra vez. `inventory-service` guarda el identificador procesado y el efecto de inventario en una única transacción local. Solo al volver del commit SQL confirma sincrónicamente el offset. Una reentrega conserva el efecto único mientras se mantengan el marcador y la continuidad de los datos. No hay exactly-once distribuido ni transacción compartida entre PostgreSQL y Kafka.

## Arquitectura

```mermaid
flowchart LR
  Client[Desarrollador] -->|POST/GET loopback| Order[order-service]
  Order -->|transacción JDBC| Orders[(orders_db)]
  Orders -->|Outbox pendiente| Relay[Polling Publisher]
  Relay -->|produce y espera ACK| Kafka[(Kafka KRaft<br/>orders.created.v1)]
  Kafka -->|eventId estable| Inventory[inventory-service]
  Inventory -->|transacción JDBC| Stock[(inventory_db)]
  Inventory -->|commitSync después del commit SQL| Kafka
```

```mermaid
sequenceDiagram
  participant C as Cliente local
  participant O as order-service
  participant DB1 as PostgreSQL orders_db
  participant R as Relay
  participant K as Kafka
  participant I as inventory-service
  participant DB2 as PostgreSQL inventory_db
  C->>O: POST /api/v1/orders
  O->>DB1: pedido + evento Outbox en una transacción
  DB1-->>O: commit local
  O-->>C: 201 CREATED
  R->>DB1: reclamar con lease y fencing token
  R->>K: publicar con aggregateId como key
  K-->>R: ACK con partición y offset
  R->>DB1: marcar PUBLISHED con token vigente
  K->>I: OrderCreated v1
  I->>DB2: dedupe + reserva en una transacción
  DB2-->>I: commit local
  I->>K: commitSync(offset + 1)
```

Los servicios son procesos independientes y usan bases lógicamente separadas. La Outbox no se purga en el MVP; las filas pendientes y bloqueadas se conservan. Los marcadores de deduplicación tampoco se purgan. El topic tiene tres particiones; Kafka ordena dentro de cada partición. No se promete orden global ni orden de aplicación entre particiones.

## Publicaciones técnicas relacionadas

Ivan Suchan compara dos formas de publicar eventos de la Outbox en [Transactional Outbox: Polling Publisher vs. CDC con Debezium](https://ivansuchan.hashnode.dev/transactional-outbox-polling-publisher-vs-cdc-con-debezium). El artículo complementa el análisis arquitectónico del laboratorio, que utiliza Polling Publisher y no implementa captura de cambios (CDC).

## Requisitos locales

- Windows o Linux x64 con PowerShell 7.2 o superior.
- Eclipse Temurin 21.0.13.1+2 y `JAVA_HOME` apuntando a ese JDK.
- Docker Engine para Linux amd64 y Docker Compose 5.3.1.
- Conectividad a las fuentes oficiales de los insumos al preparar imágenes por primera vez. Se fijan versiones, plataforma y SHA-256; faltantes o diferencias abortan. No hay sustituciones automáticas ni garantía de builds bit a bit.

Puertos predeterminados: Order Service `38081`, Inventory Service `38082`, PostgreSQL `35432` y Kafka `39092`. Todos los puertos host se enlazan a loopback. Asegura que estén libres antes de iniciar.

## Preparar las imágenes

Desde la raíz del checkout, en PowerShell 7:

```powershell
$runId = [Guid]::NewGuid().ToString('N')
$record = Join-Path ([IO.Path]::GetTempPath()) "pub004-$runId.json"
pwsh -NoProfile -File scripts/Prepare-Stage1Images.ps1 -RunId $runId -RecordPath $record
```

El procedimiento verifica los hashes de insumos, las firmas APK y la autenticidad Go cuando corresponde. La instalación de paquetes del sistema es offline. Puedes reutilizar un caché de artefactos solo si cada entrada vuelve a pasar su verificación; para desactivar el caché Docker en una preparación independiente usa `-NoCache`. No publiques el registro, caché, credenciales ni descargas.

## Configurar e iniciar el laboratorio

1. Copia `infra/.env.example` a `infra/.env` y reemplaza cada marcador por una contraseña local única, alfanumérica. No compartas ni confirmes ese archivo; está excluido de Git.

   ```powershell
   Copy-Item infra/.env.example infra/.env
   ```

2. Carga las variables, asocia las imágenes al registro verificado y arranca un proyecto Compose propio. Sustituye `$record` por la ruta guardada al preparar las imágenes.

   ```powershell
   Get-Content infra/.env | ForEach-Object {
       if ($_ -match '^([A-Z][A-Z0-9_]*)=(.*)$') {
           [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process')
       }
   }
   . ./scripts/Stage1ImageRun.ps1
   $run = Read-Stage1ImageRun $record
   $env:PUB004_POSTGRES_IMAGE = $run.images.postgres.tag
   $env:PUB004_KAFKA_IMAGE = $run.images.kafka.tag
   $project = "pub004-$($run.runId)"
   $compose = @('compose', '-p', $project, '--env-file', 'infra/.env',
       '-f', 'infra/docker-compose.yml', '-f', 'infra/docker-compose.security-candidate.yml')
   docker @compose up -d --pull never
   docker @compose ps -a
   docker @compose logs postgres-bootstrap kafka-bootstrap
   ```

   Espera hasta que `postgres` y `kafka` indiquen `healthy`, y ambos inicializadores `Exited (0)`. `kafka-bootstrap` crea `orders.created.v1` con tres particiones, factor de replicación 1 y retención indefinida. Ante otro código de salida, revisa el log antes de arrancar las JVM.

3. Ejecuta ambos servicios en terminales separadas desde la raíz. El primer comando carga las credenciales del mismo archivo local:

   ```powershell
   Get-Content infra/.env | ForEach-Object {
       if ($_ -match '^([A-Z][A-Z0-9_]*)=(.*)$') {
           [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process')
       }
   }
   $env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:39092'
   java -jar order-service/target/order-service-0.1.0-SNAPSHOT.jar
   ```

   ```powershell
   # En otra terminal, carga de nuevo infra/.env y luego:
   $env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:39092'
   java -jar inventory-service/target/inventory-service-0.1.0-SNAPSHOT.jar
   ```

   Los servicios requieren las credenciales Runtime y Migrator de su base respectiva, definidas en `infra/.env`. El usuario Runtime no posee DDL. La aplicación rechaza solicitudes que no vengan por la autoridad loopback esperada.

4. Comprueba salud:

   ```powershell
   Invoke-RestMethod http://127.0.0.1:38081/actuator/health
   Invoke-RestMethod http://127.0.0.1:38082/actuator/health
   ```

## Crear y consultar un pedido

Envía una orden sintética. Una respuesta `201` significa que el pedido y la fila Outbox confirmaron en PostgreSQL; la publicación y la reserva de inventario son asíncronas.

```powershell
$body = '{"items":[{"sku":"LAB-A","quantity":2}]}'
$created = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:38081/api/v1/orders `
    -ContentType 'application/json' -Body $body
$created
$location = "http://127.0.0.1:38081/api/v1/orders/$($created.orderId)"
Invoke-RestMethod -Method Get -Uri $location
```

La respuesta incluye `orderId`, `correlationId`, `CREATED` y líneas normalizadas por SKU. La cabecera `Location` apunta al `GET`; `X-Correlation-Id` se acepta o genera. El evento `OrderCreated v1` conserva `eventId`, `aggregateId`, `occurredAt`, `correlationId` y `payload` según el [contrato y ejemplo](docs/architecture/contracts/order-created-v1.example.json). Un evento solo reduce stock si el SKU está cargado y hay unidades; de lo contrario queda un resultado de negocio rechazado y visible, no se reserva parcialmente.

## Pruebas automatizadas

Desde un checkout preparado, configura el JDK aprobado y ejecuta todos los módulos:

```powershell
pwsh -NoProfile -File scripts/Validate-Stage1Checkout.ps1 -Reuse -RecordPath $record
```

También puede ejecutarse `./mvnw verify` en Linux o `mvnw.cmd verify` en Windows, con Docker accesible y las imágenes de Testcontainers seleccionadas mediante las propiedades `pub004.postgres.test-image` y `pub004.kafka.test-image`. Las pruebas usan PostgreSQL y Kafka reales en contenedores efímeros. La salida Maven distingue `BUILD SUCCESS` de errores; consulta Surefire y Failsafe para recuentos y fallos.

La suite automatizada cubre el contrato HTTP y rollback local, claims `SKIP LOCKED`, lease/fencing, ACK Kafka y backoff, duplicados e idempotencia, rollback del consumidor y detención ante eventos inválidos. P11 de CI detiene y reinicia el mismo contenedor Kafka durante la llamada real a `commitSync`; exige que el offset N permanezca confirmado, la reentrega del mismo eventId y ningún segundo descuento. Una prueba separada inyecta una excepción previa al envío. Consulta la [matriz de escenarios](docs/architecture/validation.md) para distinguir controles.

La prueba de integración cubre un error PostgreSQL posterior al ACK. La validación distribuida de CI agrega P05/P06: mantiene bloqueada la finalización SQL tras el ACK real, mata el proceso relay, mide el vencimiento de la lease y verifica la republicación del mismo envelope en dos offsets distintos.

### Ejecutar validación distribuida de etapa 5

Tras completar `Validate-Stage1Checkout.ps1` y `mvnw verify`, se pueden reutilizar las imágenes y el registro preparados para P05/P06 y P13. El registro y los informes Trivy deben estar en el directorio de evidencias; el script no reconstruye imágenes:

```powershell
pwsh -NoProfile -File scripts/Invoke-Stage5Scenarios.ps1 `
  -RecordPath $record `
  -EvidenceDirectory $evidence `
  -OrderCount 3
```

P13 usa N=3, el lote aprobado de cantidades 1, 2 y 1. El script verifica los IDs OCI contra Trivy, inicia un proyecto Compose propio, correlaciona pedido, Outbox, posición Kafka y marcador de inventario, repite un evento ya procesado y comprueba que no cambien conteos ni stock. Captura JSON y logs; detiene solo sus procesos y servicios Compose y preserva volúmenes.

## Reproducir fallos y recuperarse

### Kafka no disponible

Detén solo el broker de tu proyecto Compose, conservando su volumen:

```powershell
docker @compose stop kafka
```

Envía un `POST` válido. El servicio de pedidos debe devolver `201`; pedido y Outbox se confirman aunque Kafka no esté disponible. Inspecciona la Outbox en `orders_db`: la fila debe seguir recuperable y sus intentos deben avanzar con backoff. Restaura el mismo broker sin recrear el volumen:

```powershell
docker @compose start kafka
docker @compose ps
```

Cuando vuelva a estar saludable, el relay publicará el mismo `eventId`; el consumidor confirma el offset después de su transacción local. Comprueba que el marcador de ese evento es único y que una reentrega no descuenta stock otra vez. No cambies offsets manualmente ni borres filas durante el ejercicio.

### Duplicados, errores permanentes y recuperación

Los fixtures de integración producen duplicados, un identificador con envelope distinto, stock insuficiente, SKU desconocido, rollback y error permanente. El consumidor no salta un evento defectuoso: conserva el offset anterior y detiene el listener. Investiga el código de error y el estado usando consultas read-only; recupera según el runbook de arquitectura antes de reanudar el grupo. Los mecanismos de inyección viven solo en pruebas y no se exponen como endpoints o configuración remota.

### Observar crecimiento y horizonte de idempotencia

Antes y después de crear pedidos de prueba, compara los conteos desde conexiones de solo lectura a cada base:

```sql
-- orders_db
SELECT status, count(*) FROM orders_app.outbox_events GROUP BY status ORDER BY status;
SELECT count(*) AS orders FROM orders_app.orders;

-- inventory_db
SELECT outcome, count(*) FROM inventory_app.processed_order_events GROUP BY outcome ORDER BY outcome;
SELECT sku, available_units FROM inventory_app.inventory_stock ORDER BY sku;
```

Cada pedido confirmado agrega una fila de pedido y una de Outbox; cada evento nuevo resuelto agrega un marcador de deduplicación. Republicar un evento o consumir una copia con el mismo `eventId` y payload no agrega otro marcador ni repite el efecto de stock. El MVP no purga Outbox ni marcadores: los conteos crecen con el uso. Si un operador elimina un marcador y luego reproduce un evento antiguo, se pierde la protección local de idempotencia para ese identificador. No borres filas para ejecutar el ejercicio; usa una base nueva del laboratorio para comparar escenarios.

## Detener sin borrar los datos

Interrumpe únicamente las dos JVM que iniciaste con `Ctrl+C`. Después detén los servicios del proyecto propio:

```powershell
docker @compose stop
```

Esto conserva volúmenes, topic, offsets, historial Flyway y Outbox. No uses `docker compose down -v` ni `docker system prune`. No detengas contenedores de otros proyectos.

## Límites del laboratorio

- Dos servicios y bases lógicamente separadas demuestran límites de transacciones locales; no forman una transacción distribuida.
- La entrega del relay es al menos una vez. Duplicados son posibles; la idempotencia limita el efecto mientras persista el marcador correspondiente.
- Kafka local usa una instancia, PLAINTEXT y factor de replicación 1; PostgreSQL también es una sola instancia. No son configuraciones de alta disponibilidad.
- El orden es por partición y puede invertirse entre particiones. No hay orden global.
- Los datos son sintéticos, la API es de loopback, no hay frontend ni purga automática. El laboratorio no implementa operación, alertamiento ni gestión de secretos productivos.
- La entrega es at-least-once y el resultado de `commitSync` puede ser ambiguo si se pierde la respuesta. P11 demuestra una caída controlada del broker donde el offset N no avanzó y se observó la reentrega; no implica que todo resultado ambiguo revierta el offset.

Diseño, modelo, versiones y estrategia de validación: [arquitectura](docs/architecture/architecture.md), [datos](docs/architecture/data-model.md), [infraestructura](docs/architecture/infrastructure.md), [pruebas](docs/architecture/validation.md) y [entrega](docs/architecture/delivery.md).
