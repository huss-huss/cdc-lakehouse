-- Source app schema: a small shop. Runs once on first container start.

CREATE TABLE customers (
    id          bigserial PRIMARY KEY,
    email       text        NOT NULL UNIQUE,
    full_name   text        NOT NULL,
    country     char(2)     NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    id           bigserial PRIMARY KEY,
    customer_id  bigint        NOT NULL REFERENCES customers (id),
    status       text          NOT NULL
        CHECK (status IN ('pending', 'paid', 'shipped', 'delivered', 'cancelled')),
    amount       numeric(10,2) NOT NULL CHECK (amount >= 0),
    currency     char(3)       NOT NULL,
    created_at   timestamptz   NOT NULL DEFAULT now(),
    updated_at   timestamptz   NOT NULL DEFAULT now()
);

CREATE TABLE payments (
    id          bigserial PRIMARY KEY,
    order_id    bigint        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    amount      numeric(10,2) NOT NULL,
    method      text          NOT NULL CHECK (method IN ('card', 'bank_transfer', 'wallet')),
    created_at  timestamptz   NOT NULL DEFAULT now()
);

-- FULL: update/delete events carry the whole old row, not just the key.
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE orders    REPLICA IDENTITY FULL;
ALTER TABLE payments  REPLICA IDENTITY FULL;

-- Debezium (pgoutput plugin) reads changes for the tables in this publication.
-- TRUNCATE is not published: a truncate has no per-row events, so it can't be merged into
-- silver. Truncating a source table needs a re-snapshot (see docs/runbook.md).
CREATE PUBLICATION cdc_pub FOR TABLE customers, orders, payments
    WITH (publish = 'insert, update, delete');
