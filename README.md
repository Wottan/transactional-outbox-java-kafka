# transactional-outbox-java-kafka

Laboratorio educativo de Ivan Suchan para estudiar Transactional Outbox, deduplicación y recuperación ante fallos. La etapa 1 prepara dos servicios Java independientes, sus bases PostgreSQL y un broker Kafka KRaft. Los servicios exponen salud local. Los flujos de pedidos, publicación y consumo corresponden a etapas posteriores.

## Requisitos

En Windows o Linux x64, instala PowerShell 7.2 o superior, Eclipse Temurin 21.0.13.1+2 y Docker Engine Linux amd64 con Compose 5.3.1. Configura JAVA_HOME con ese JDK. El Wrapper descarga Maven 3.9.16 y verifica su checksum.

## Preparación de las imágenes de etapa 1

Desde la raíz, crea una ejecución con un registro propio. Conserva la ruta del registro para reutilizar las imágenes:

```powershell
$runId = [Guid]::NewGuid().ToString('N')
$record = Join-Path ([IO.Path]::GetTempPath()) "pub004-$runId.json"
pwsh -NoProfile -File scripts/Prepare-Stage1Images.ps1 -RunId $runId -RecordPath $record
```

El script descarga 25 artefactos exactos, verifica sus SHA-256 y consulta sumdb con el cliente Go fijado. La instalación APK verifica las firmas con las claves de las bases aprobadas y se ejecuta sin red. Puedes reutilizar un caché externo con `-CacheDirectory <ruta>`. Los archivos se nombran por SHA-256 en minúsculas y se vuelven a verificar. En una validación independiente usa `-NoCache` para desactivar el caché de construcción Docker.

La construcción depende de la disponibilidad de las revisiones originales en Alpine, GitHub, el proxy y la base de sumas de Go, y de las bases OCI en sus registros. Ante insumos ausentes o alterados, firmas inválidas o plataforma incompatible, el proceso se detiene. El inventario `infra/images/inputs.lock.json` registra la procedencia. Los APK, gosu y los módulos Go mantienen sus licencias originales. El repositorio no redistribuye los binarios ni las imágenes derivadas. Reconstruir con insumos exactos no garantiza igualdad bit a bit del resultado OCI.

El registro se escribe cuando ambas imágenes están listas. Contiene las etiquetas exclusivas, los IDs, la plataforma y la huella del inventario. Para verificar la configuración Compose y ejecutar Maven con esas imágenes, usa `pwsh -NoProfile -File scripts/Validate-Stage1Checkout.ps1 -Reuse -RecordPath $record`. Para integrar preparación y Maven en una sola ejecución, omite ambos argumentos.

## Arranque local

1. Copia infra/.env.example como infra/.env y genera valores distintos para sus cinco contraseñas. El archivo es local y está excluido de Git. Usa valores alfanuméricos para que Compose y la carga de variables en la terminal los interpreten igual.
2. Desde la raíz, inicializa PostgreSQL y Kafka, y consulta el estado hasta que postgres y kafka estén saludables y ambos servicios bootstrap figuren como Exited (0). Si un bootstrap termina con otro código, revisa sus logs antes de arrancar las JVM.

   ```powershell
   . ./scripts/Stage1ImageRun.ps1
   $run = Read-Stage1ImageRun $record
   $env:PUB004_POSTGRES_IMAGE = $run.images.postgres.tag
   $env:PUB004_KAFKA_IMAGE = $run.images.kafka.tag
   $compose = @('compose', '-p', "pub004-$($run.runId)", '--env-file', 'infra/.env',
                '-f', 'infra/docker-compose.yml', '-f', 'infra/docker-compose.security-candidate.yml')
   docker @compose up -d --pull never
   docker @compose ps -a
   docker @compose logs postgres-bootstrap kafka-bootstrap
   ```

3. Ejecuta `pwsh -NoProfile -File scripts/Validate-Stage1Checkout.ps1 -Reuse -RecordPath $record` si todavía no ejecutaste Maven. Las pruebas de integración usan recursos efímeros propios.
4. Abre dos terminales, carga las variables locales en cada una y ejecuta un JAR por terminal desde la raíz.

   PowerShell

   ```powershell
   Get-Content infra/.env | ForEach-Object {
       if ($_ -match '^([A-Z][A-Z0-9_]*)=(.*)$') {
           [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process')
       }
   }
   java -jar order-service/target/order-service-0.1.0-SNAPSHOT.jar
   # En otra terminal con las mismas variables:
   java -jar inventory-service/target/inventory-service-0.1.0-SNAPSHOT.jar
   ```

   POSIX

   ```sh
   set -a
   . ./infra/.env
   set +a
   java -jar order-service/target/order-service-0.1.0-SNAPSHOT.jar
   # En otra terminal con las mismas variables:
   java -jar inventory-service/target/inventory-service-0.1.0-SNAPSHOT.jar
   ```

5. Comprueba salud con `curl http://127.0.0.1:38081/actuator/health` y `curl http://127.0.0.1:38082/actuator/health`. En PowerShell puedes usar `curl.exe`. PostgreSQL escucha en `127.0.0.1:35432` y Kafka en `127.0.0.1:39092`. Los servicios JVM usan por defecto las bases `orders_db` e `inventory_db`. Para un segundo laboratorio, usa un nombre Compose distinto y puertos separados, y ajusta los puertos JVM y sus variables JDBC/Kafka.

Para detener el laboratorio, interrumpe las JVM que iniciaste y ejecuta `docker @compose stop` con los argumentos de esa ejecución. Los volúmenes conservan las bases, el historial Flyway y el estado de Kafka. Los bootstrap detectan configuraciones incompatibles y conservan los datos. Usa volúmenes de procedencia conocida. Si reutilizas uno con cambios manuales, comprueba los permisos efectivos además del historial de Flyway. Mantén desactivado el logging detallado de sentencias durante el aprovisionamiento y revisa los errores antes de compartirlos.

Consulta el [diseño](docs/architecture/architecture.md), las [versiones](docs/architecture/infrastructure.md) y la [licencia MIT](LICENSE).
