# ADR 0003 — Deduplicación transaccional y offset posterior

- Estado: Propuesto
- Fecha: 2026-12-06

## Contexto

Un duplicado simultáneo, un rollback local y un fallo de commit de offset deben dejar una historia verificable.

## Decisión

Adquirir `event_id` mediante restricción única y mantener el resultado y stock en una transacción local. Confirmar explícitamente en el hilo del consumidor el offset de la partición después del commit. Un rechazo de negocio termina con resultado durable y ACK. Un mensaje ilegible, una colisión de identidad o un fallo irrecuperable detienen la escucha sin avanzar por encima del registro.

## Alternativas

Confirmar antes del commit SQL puede perder efectos. Un commit Kafka transaccional resuelve operaciones Kafka coordinadas, pero no abarca la transacción JDBC local. Un DLT con salto automático añade otra publicación y altera la demostración de recuperación secuencial.

## Consecuencias

Se conserva la posibilidad de reentregar con efecto único mientras persista el historial de deduplicación. Un evento irresoluble reduce disponibilidad hasta la intervención operativa. Las consultas de inspección muestran la diferencia entre rechazo de negocio y fallo técnico.
