# Infraestructura y versiones · PUB-004

## Referencia verificable

| Componente | Selección | Fuente |
| --- | --- | --- |
| Java | Eclipse Temurin 21.0.13.1+2, compilar con release 21 | [Release Temurin](https://github.com/adoptium/temurin21-binaries/releases/tag/jdk-21.0.13.1%2B2) |
| Spring Boot | 4.0.10, BOM común de build | [Requisitos oficiales](https://docs.spring.io/spring-boot/4.0/system-requirements.html) |
| Spring JDBC, Spring Kafka | 7.0.11 y 4.0.9 | [BOM y coordenadas](https://docs.spring.io/spring-boot/4.0/appendix/dependency-versions/coordinates.html) |
| PostgreSQL, JDBC | 16.16, imagen de referencia postgres:16.16 y driver 42.7.14 del BOM | [PostgreSQL 16.16](https://www.postgresql.org/docs/release/16.16/) · [Imagen oficial](https://hub.docker.com/_/postgres) · [BOM](https://docs.spring.io/spring-boot/4.0/appendix/dependency-versions/coordinates.html) |
| Apache Kafka | 4.1.2 en cliente BOM e imagen apache/kafka:4.1.2 | [Descargas oficiales](https://kafka.apache.org/community/downloads/#4.1.2) · [BOM](https://docs.spring.io/spring-boot/4.0/appendix/dependency-versions/coordinates.html) |
| Flyway | 11.14.1, core y módulo database-postgresql | [BOM](https://docs.spring.io/spring-boot/4.0/appendix/dependency-versions/coordinates.html) |
| Maven Wrapper / Maven | 3.3.4, tipo only-script con distributionSha256Sum, Maven 3.9.16 | [Wrapper](https://github.com/apache/maven-wrapper/releases/tag/maven-wrapper-3.3.4) · [Maven](https://maven.apache.org/docs/3.9.16/release-notes.html) |
| JUnit | Jupiter 5.14.5 / Platform 1.14.5, BOM JUnit fijado como override de junit-jupiter.version en el parent Maven | [JUnit](https://docs.junit.org/5.14.5/release-notes.html) · [Override de dependencias](https://docs.spring.io/spring-boot/maven-plugin/using.html) |
| Testcontainers | 2.0.5, módulos postgres y Kafka más core, lifecycle explícito en JUnit | [BOM](https://docs.spring.io/spring-boot/4.0/appendix/dependency-versions/coordinates.html) · [Módulo Kafka](https://java.testcontainers.org/modules/kafka/) |
| Docker Compose | 5.3.1, Docker Engine de referencia 29.6.2 | [Compose](https://github.com/docker/compose/releases/tag/v5.3.1) · [Engine](https://docs.docker.com/engine/release-notes/29/) |
| GitHub Actions | Servicio hospedado sin versión de producto seleccionable, runner ubuntu-24.04. checkout v6.0.2 a de0fac2e4500dabe0009e67214ff5f5447ce83dd y setup-java v5.2.0 a be666c2fcd27ec809703dec50e508c2fdc7f6654 | [Runner](https://github.com/actions/runner-images/blob/main/images/ubuntu/Ubuntu2404-Readme.md) · [Checkout](https://github.com/actions/checkout/commit/de0fac2e4500dabe0009e67214ff5f5447ce83dd) · [Setup Java](https://github.com/actions/setup-java/commit/be666c2fcd27ec809703dec50e508c2fdc7f6654) |

Boot 4.0 conserva Java 21 y evita adoptar la línea 3.5 al final de soporte OSS. La excepción al BOM incluye JUnit 5 y los overrides de seguridad at.yawk.lz4:lz4-java 1.11.4 y org.xerial.snappy:snappy-java 1.1.10.9. Se mantienen Spring Boot 4.0.10, Spring Kafka 4.0.9 y Kafka Client 4.1.2. La revalidación final del cliente queda pendiente. Usar Jupiter y Testcontainers explícitos, con arranque de las aplicaciones en integración mediante API de Boot o como procesos. Evitar el starter de pruebas de Boot y sus extensiones si requieren JUnit 6. Verificar árbol resuelto y descubrimiento real de tests con Surefire y Failsafe antes de aceptar la primera entrega. Los números son referencias documentales, con build y compatibilidad dinámica pendientes. Validar disponibilidad de imágenes por plataforma, registrar digest y checksum oficial de Maven antes de generar el Wrapper, y revisar vulnerabilidades sobre dependencias resueltas. [Fin de soporte de Boot 3.5](https://spring.io/blog/2026/06/25/spring-boot-3-5-16-available-now/).

## Topología local

Un proyecto Compose pub004-outbox con red propia, volúmenes propios y nombres derivados del proyecto. Un segundo checkout necesita override de proyecto y puertos. Evitar nombres globales o volúmenes externos. El camino básico levanta PostgreSQL y Kafka por Compose y ejecuta ambas JVMs en el host con Maven Wrapper. Ambas aplicaciones enlazan a 127.0.0.1. Aplicar el límite HTTP de la estrategia de seguridad aunque el cliente esté en el host. Tabla de puertos de host:

| Componente | Puerto | Destino |
| --- | --- | --- |
| order-service | 38081 | HTTP loopback, JVM local |
| inventory-service | 38082 | HTTP loopback, solo salud |
| PostgreSQL | 35432 | loopback a postgres:5432 |
| Kafka | 39092 | loopback a listener EXTERNAL :39092 |
| Kafka UI opcional | 38090 | reservado, no incluido en el MVP |

Broker único KRaft de rol combinado, node ID 1, cluster ID estable para el volumen, controller en red interna por kafka:9093. INTERNAL se anuncia en kafka:9092 y EXTERNAL en 127.0.0.1:39092. Factor de replicación e ISR mínimo 1, offsets.topic.replication.factor=1, offsets.retention.minutes=10080 y offsets.retention.check.interval.ms=600000. Estos parámetros conservan metadata de grupos por separado del log del topic. Desactivar creación implícita de topics. Crear orders.created.v1 con tres particiones, cleanup.policy=delete y retención por tiempo y tamaño deshabilitada (-1/-1). Verificar configuración vía Admin API antes del ejercicio. Salud con consulta al broker, no solo apertura TCP. El nodo local no demuestra alta disponibilidad. La API de pedidos arranca con la BD lista aun cuando Kafka esté caído. [Listeners y configuración del broker](https://kafka.apache.org/41/generated/kafka_config.html) · [Red Compose](https://docs.docker.com/compose/how-tos/networking/).

Un PostgreSQL físico aloja dos bases, orders_db e inventory_db, con credenciales y esquemas propios. Reduce memoria, puertos e inicialización frente a dos instancias y conserva límites locales. Una caída de proceso afecta ambas bases. Bootstrap idempotente crea roles y bases sin borrar ni reescribir datos. Validar conexión real de cada rol y ejecutar Flyway por base. Un volumen incompatible debe dar un diagnóstico conservando datos. Durante el ejercicio solo detener o reanudar el servicio kafka del proyecto propio, conservando volumen y puertos. Para pruebas aisladas, los puertos Testcontainers son dinámicos.

## CI previsto

En pull_request ejecutar ./mvnw -B verify en Ubuntu, con ambas suites y Testcontainers, sin credenciales privadas. El runner administrado evoluciona. Registrar imagen de runner y Docker de cada ejecución. Fallar si la suite de integración se omite por falta de Docker. contents: read y persist-credentials: false. Ejecutar PR no confiables en runners hospedados efímeros, sin pull_request_target, sin secretos y sin interpolación directa de metadatos del PR en scripts. Sin publicación, despliegue ni workflow ejecutado en esta fase. [Uso seguro de Actions](https://docs.github.com/en/actions/reference/security/secure-use).

## Candidatos diferenciales de etapa 1

PostgreSQL de evaluación mantiene 16.16 sobre Alpine 3.24, con gosu 1.20, Go 1.27.4 y x/sys v0.44.0. La reconstrucción con APK locales exactos y compilación Go offline produjo el índice local sha256:f2511d7a4c8c086a9035087a82134d9ca54c5c522baae239a3c9050402aaaab2 y el manifiesto linux/amd64 sha256:6ca76bdca1a0c3cf48ce5cdbab4b7ae151377b8adfa0a87a04a571de33f79a08. Este digest es candidato a escaneo, Flyway y persistencia sobre volúmenes nuevos. Los fixtures admiten el pin de evaluación vía propiedad JVM. El Compose original conserva su ruta de uso y sus volúmenes. El candidato usa un proyecto separado.

Kafka de evaluación conserva los JAR de la base oficial 4.3.2 linux/amd64 sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30. El build actualizó APK de Alpine 3.24 y restauró USER appuser. Índice local sha256:81b30aef3f703f00e0c3ceb5edf4d273c0776e8108763196e3102fbf50a8eb3c. Manifiesto linux/amd64 sha256:8e4a6188b825d4c6d686c3d829cee30e52c29b44e0d80daf493f6b697b8f33ea. El cliente se mantiene en 4.1.2. Quedan pendientes la comparación byte a byte de JAR, el escaneo OS+Java y la revalidación KRaft y codecs. El archivo infra/docker-compose.security-candidate.yml selecciona ambas imágenes locales para un proyecto nuevo y no modifica el Compose aprobado.

## Adenda diferencial de reproducibilidad pública

El Compose base y los digests anteriores documentan el camino histórico. El camino público combina el Compose base con infra/docker-compose.security-candidate.yml y usa las dos imágenes remediadas de una ejecución propia. Prepare-Stage1Images.ps1 verifica los insumos fijados de los proveedores originales, usa sumdb con el cliente Go oficial y construye con la instalación APK offline. Windows y Linux x64 usan un motor Docker Linux amd64. La disponibilidad futura de las revisiones exactas depende de los proveedores.

Las etiquetas public-<ejecución> son independientes de locked-amd64. El registro JSON enlaza la huella del inventario, las etiquetas, los IDs y las plataformas, y se escribe solo tras preparar ambas imágenes. El override exige las etiquetas de la ejecución. Validate-Stage1Checkout.ps1 verifica su correspondencia con los IDs y pasa a Maven la etiqueta PostgreSQL por propiedad, conservando los valores históricos de Java.

CI y la validación independiente solicitan una construcción sin caché Docker. La fase Maven admite reutilizar el registro sin construir. La evidencia de este cambio es estática. Los nuevos digests, escaneos Trivy y OSV, arranque Compose, codecs y persistencia requieren validación dinámica. Los informes anteriores siguen asociados a sus imágenes y entradas originales.
