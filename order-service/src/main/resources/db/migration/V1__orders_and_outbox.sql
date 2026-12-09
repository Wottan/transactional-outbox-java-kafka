CREATE TABLE orders_app.orders (
    order_id uuid PRIMARY KEY,
    correlation_id uuid NOT NULL,
    status varchar(16) NOT NULL CHECK (status = 'CREATED'),
    created_at timestamptz NOT NULL
);

CREATE TABLE orders_app.order_items (
    order_id uuid NOT NULL REFERENCES orders_app.orders (order_id),
    sku varchar(32) NOT NULL CHECK (sku COLLATE "C" ~ '^[A-Z0-9][A-Z0-9_-]{0,31}$'),
    quantity integer NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    PRIMARY KEY (order_id, sku)
);

CREATE TABLE orders_app.outbox_events (
    event_id uuid PRIMARY KEY,
    aggregate_id uuid NOT NULL REFERENCES orders_app.orders (order_id),
    correlation_id uuid NOT NULL,
    event_type varchar(40) NOT NULL CHECK (event_type = 'OrderCreated'),
    event_version smallint NOT NULL CHECK (event_version = 1),
    occurred_at timestamptz NOT NULL,
    envelope bytea NOT NULL CHECK (octet_length(envelope) BETWEEN 1 AND 65536),
    status varchar(16) NOT NULL,
    attempt_count bigint NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at timestamptz,
    claim_token uuid,
    lease_until timestamptz,
    last_error_code varchar(64),
    published_at timestamptz,
    published_topic varchar(255) CHECK (length(published_topic) > 0),
    published_partition integer CHECK (published_partition >= 0),
    published_offset bigint CHECK (published_offset >= 0),
    UNIQUE (aggregate_id, event_type),
    CONSTRAINT outbox_publication_metadata CHECK (
        (published_at IS NOT NULL) = (status = 'PUBLISHED')
        AND (published_topic IS NOT NULL) = (status = 'PUBLISHED')
        AND (published_partition IS NOT NULL) = (status = 'PUBLISHED')
        AND (published_offset IS NOT NULL) = (status = 'PUBLISHED')
    ),
    CONSTRAINT outbox_lifecycle CHECK (
        (status = 'PENDING' AND next_attempt_at IS NOT NULL AND claim_token IS NULL AND lease_until IS NULL)
        OR (status = 'IN_FLIGHT' AND next_attempt_at IS NULL AND claim_token IS NOT NULL AND lease_until IS NOT NULL)
        OR (status = 'PUBLISHED' AND next_attempt_at IS NULL AND claim_token IS NULL AND lease_until IS NULL)
        OR (status = 'BLOCKED' AND next_attempt_at IS NULL AND claim_token IS NULL AND lease_until IS NULL
            AND last_error_code IS NOT NULL AND length(last_error_code) > 0)
    )
);

CREATE INDEX outbox_pending_schedule_idx
    ON orders_app.outbox_events (next_attempt_at, event_id)
    WHERE status = 'PENDING';

CREATE INDEX outbox_expired_leases_idx
    ON orders_app.outbox_events (lease_until, event_id)
    WHERE status = 'IN_FLIGHT';

GRANT SELECT, INSERT ON orders_app.orders, orders_app.order_items, orders_app.outbox_events TO orders_runtime;
GRANT UPDATE (status, attempt_count, next_attempt_at, claim_token, lease_until, last_error_code,
              published_at, published_topic, published_partition, published_offset)
    ON orders_app.outbox_events TO orders_runtime;