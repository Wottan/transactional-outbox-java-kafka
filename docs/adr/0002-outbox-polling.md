# ADR 0002 — Polling Publisher con lease y cierre condicionado

- Estado: Propuesto
- Fecha: 2026-12-06

## Contexto

El relay debe sobrevivir a fallos antes o después de publicar y permitir que otra instancia recupere eventos abandonados.

## Decisión

Usar Spring JDBC, `FOR UPDATE SKIP LOCKED` y un lease con token por intento en una transacción corta. Publicar fuera de esa transacción. Marcar publicado solo tras metadata de ACK y con un update condicionado por el token vigente.

## Alternativas

Mantener el bloqueo durante I/O concentra el ciclo en una transacción, pero retiene conexión y fila durante fallos de Kafka. CDC con Debezium requiere replicación lógica, slots y Kafka Connect. El ejemplo no necesita esa infraestructura para demostrar la ventana de fallo.

## Consecuencias

Una caducidad puede permitir dos envíos y el token impide que un intento desplazado haga un cierre SQL tardío. La idempotencia del productor cubre reintentos del cliente Kafka. La deduplicación del consumidor cubre republicaciones de aplicación. Se conservan filas recuperables y bloqueadas.
