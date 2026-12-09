# ADR 0004 — Evento JSON versionado y orden por partición

- Estado: Propuesto
- Fecha: 2026-12-06

## Contexto

El tipo de evento y su identidad deben permanecer observables en los escenarios de duplicación y orden.

## Decisión

Publicar `OrderCreated` v1 como JSON validado, con `aggregateId` como key, `eventId` estable, `correlationId` y un topic versionado de tres particiones. Controlar la evolución con esquemas versionados y fixtures. Retener el historial relacional dentro del MVP.

## Alternativas

Un topic de una partición simplifica la secuencia pero impide demostrar inversión entre particiones. Un registro externo de esquemas automatiza parte de la compatibilidad y aumenta los componentes del laboratorio.

## Consecuencias

El orden del broker existe dentro de cada partición. La key no establece orden global de creación ni cubre efectos entre particiones. Una nueva versión del evento exige preparar y probar una transición explícita.
