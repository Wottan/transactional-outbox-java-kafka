# ADR 0001 — Dos aplicaciones y dos bases lógicas

- Estado: Propuesto
- Fecha: 2026-12-06

## Contexto

PUB-004 demuestra la separación de transacciones, la caída del broker y la consistencia eventual entre pedidos e inventario.

## Decisión

Ejecutar `order-service` e `inventory-service` con módulos internos por dominio y una instancia PostgreSQL que aloja dos bases con credenciales y permisos separados. Ambos servicios pueden arrancar y detenerse por separado. Kafka es la única integración operativa entre dominios.

## Alternativas

Un monolito puede ejemplificar SQL local, pero enmascara las operaciones y fallos independientes de los procesos. Dos instancias PostgreSQL agregarían contenedores y configuración, con beneficio para pruebas de caída física independiente.

## Consecuencias

Se preservan las fronteras lógicas requeridas. Una caída física de PostgreSQL afecta ambos dominios y se explica como restricción del laboratorio. Se reduce la infraestructura necesaria para un checkout local.
