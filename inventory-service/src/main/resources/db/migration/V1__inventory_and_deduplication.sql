CREATE TABLE inventory_app.inventory_stock (
    sku varchar(32) PRIMARY KEY CHECK (sku COLLATE "C" ~ '^[A-Z0-9][A-Z0-9_-]{0,31}$'),
    available_units integer NOT NULL CHECK (available_units >= 0),
    updated_at timestamptz NOT NULL
);

CREATE TABLE inventory_app.processed_order_events (
    event_id uuid PRIMARY KEY,
    aggregate_id uuid NOT NULL,
    correlation_id uuid NOT NULL,
    envelope jsonb NOT NULL CHECK (jsonb_typeof(envelope) = 'object'),
    processed_at timestamptz,
    outcome varchar(32) NOT NULL,
    first_topic varchar(255) NOT NULL CHECK (length(first_topic) > 0),
    first_partition integer NOT NULL CHECK (first_partition >= 0),
    first_offset bigint NOT NULL CHECK (first_offset >= 0),
    CONSTRAINT processed_event_outcome CHECK (
        (outcome = 'PROCESSING' AND processed_at IS NULL)
        OR (outcome IN ('APPLIED', 'REJECTED_INSUFFICIENT_STOCK', 'REJECTED_UNKNOWN_SKU')
            AND processed_at IS NOT NULL)
    )
);

GRANT SELECT ON inventory_app.inventory_stock, inventory_app.processed_order_events TO inventory_runtime;
GRANT INSERT ON inventory_app.processed_order_events TO inventory_runtime;
GRANT UPDATE (available_units, updated_at) ON inventory_app.inventory_stock TO inventory_runtime;
GRANT UPDATE (outcome, processed_at) ON inventory_app.processed_order_events TO inventory_runtime;