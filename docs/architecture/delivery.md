# Entrega incremental, seguridad y publicación · PUB-004

## Plan dependiente

| Etapa | Depende de | Resultado verificable |
| --- | --- | --- |
| 1 | Architecture Gate e implementación autorizados | Parent Maven y Wrapper, módulos JVM, bootstrap aislado y migraciones V1. Verificar árbol de dependencias, JUnit 5 y arranque de los motores reales. |
| 2 | 1 | REST POST/GET con transacción pedidos + Outbox. RF-01/02 local, errores de contrato e inspección independiente. |
| 3 | 2 | Relay multinstancia y broker real. RF-03 a RF-05, fencing, ACK y recuperación. |
| 4 | 3 | Inventario, dedup concurrente, tratamiento de errores y offset explícito. RF-06 a RF-10 más reglas de stock. |
| 5 | 4 | Escenarios pedagógicos, RF-11/12 y matriz completa. Guía desde checkout limpio. Preparar CI y controles de calidad para el candidato correspondiente. |

## Seguridad del laboratorio

Límite de confianza local. API de pedidos enlazada a loopback, salud mínima sin trazas ni detalles de configuración. El laboratorio usa datos sintéticos y admite procesos locales de confianza. Mantener CORS deshabilitado, rechazar cualquier Origin y autoridades Host distintas de la dirección y puerto loopback configurados con 403, sin confiar en cabeceras forwarded. POST acepta únicamente application/json y rechaza otros medios con 415. Mantener Kafka PLAINTEXT limitado a loopback y red propia. No transportar PII. Validar tipo, tamaños, cardinalidad, UUID, SKU y cantidades antes de operar, usar SQL parametrizado y evitar deserialización polimórfica. Reservar endpoints de salud para estado, sin inyección de fallos remota.

Separar por BD: propietario/migrador con DDL limitado y cuenta de ejecución con CONNECT de su BD, USAGE de su esquema y únicamente SELECT/INSERT/UPDATE requeridos. Revocar PUBLIC CONNECT y TEMP en bases de aplicación y CREATE en public, fijar CONNECT positivo solo para cada rol en su base asignada y negativo para la otra, postgres, template1 y template0. Revocar grants PUBLIC también en bases administrativas accesibles o restringir por pg_hba mientras se preserva vía de administración explícita. Verificar con conexiones reales. Bootstrap con cuenta administrativa restringida a inicialización, nunca como usuario de aplicaciones. Usar secretos locales ignorados o variables del runner de test efímero, nunca valores reales en ejemplos, logs o argumentos. Redactar mensajes salvo IDs sintéticos, fase, categoría y posición; evitar volcar payload, URL con contraseña o configuración expandida. Contener escenarios en procesos, volúmenes y puertos propios. Las pruebas gestionan sus recursos efímeros. Operaciones sobre datos persistentes requieren autorización específica.

Controles futuros del candidato implementado: OpenAPI parser, validación de JSON Schema, SBOM CycloneDX y OSV, Trivy por digest, Gitleaks local con redacción, Actionlint y permisos, revisión de grants/migraciones y logs. Ejecutar y registrar cada control con el estado real. El Architecture Gate evalúa el diseño.

## Checkout público futuro

Estructura propuesta con pom.xml agregador, order-service/ e inventory-service/ con su pom.xml y src/{main,test}, infra/ con Compose y bootstrap propios, docs/architecture/ con diseño y contratos, docs/adr/ y docs/lab/ con guías. Código, clases, variables y contratos en inglés. Guías, ADR y Mermaid en español. El README explica arranque, parada segura, ejecución de pruebas y escenarios, y enlaza la licencia MIT existente. La compilación, las pruebas y el arranque no leen rutas privadas ni otro repositorio.

Lista autorizable, sujeta a revisión de contenido y autorización separada: README.md, LICENSE, .gitignore, .gitattributes, pom.xml, mvnw, mvnw.cmd, .mvn/wrapper/maven-wrapper.properties, order-service/pom.xml, order-service/src/{main,test}/**, inventory-service/pom.xml, inventory-service/src/{main,test}/**, infra/docker-compose.yml, infra/.env.example, infra/bootstrap/**, docs/architecture/**, docs/adr/**, docs/lab/** y .github/workflows/ci.yml. Revisar cada archivo efectivo contra esa lista antes de preparar un candidato público. El PRD aprobado se conserva localmente con vínculo a Factory. Una guía pública autocontenida puede explicar el alcance sin cambiar el candidato aprobado.

Excluir AGENTS.md, .agents/, .codex/, factory/, docs/tasks/, .harness-map.md, docs/product/requirements.md, valores .env reales, configuración privada, volúmenes, binarios, resultados, logs y respaldo de auditoría. Las rutas de Factory ya están en .git/info/exclude. Añadir exclusiones de artefactos de proyecto y del PRD local en la etapa de integración, y hacer una comprobación positiva de git ls-files y diff del índice contra la lista antes de cualquier commit autorizado. Validar el checkout limpio público sobre esa selección.

## Riesgos y seguimiento

| Riesgo | Medida y evidencia |
| --- | --- |
| ACK perdido o lease vencido con worker activo | El fencing protege el estado PostgreSQL y la dedup protege el efecto. Demostrar ACK/offset y duplicados en pruebas. |
| Fallo de offset o rebalance después de DB commit | Detener consumo antes de procesar siguientes registros en la instancia; verificar misma posición tras recuperación. |
| Error permanente bloquea una instancia | Mantener offset anterior, alerta con coordenadas y runbook de recuperación sin saltar registros de forma automática. |
| Caída de PG o Kafka único | SLA fuera de alcance; reinicio propio con volúmenes conservados y explicación del dominio compartido. |
| Retención o restauraciones desalineadas | Documentar horizonte efectivo. Medir crecimiento y conservar pendientes y marcadores. |
| Inyección de fallo expuesta o fugas de datos | Mantener fixtures fuera de artefactos JVM y comprobar los logs y el checkout candidato. |
| Configuración oficial compatible por documentación, sin ejecución aún | Confirmar imagen y digest, árbol de dependencias y pruebas reales en la primera etapa autorizada. |
