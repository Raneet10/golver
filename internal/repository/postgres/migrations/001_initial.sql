CREATE TYPE IF NOT EXISTS order_status AS ENUM (
    'DETECTED', 'DECODED', 'AUCTION_OPEN', 'AUCTION_WON',
    'FILLING', 'FILLED', 'SETTLING', 'SETTLED',
    'AUCTION_EXPIRED', 'FILL_FAILED'
);

CREATE TABLE IF NOT EXISTS orders (
    order_id          TEXT         PRIMARY KEY,
    origin_chain_id   BIGINT       NOT NULL,
    dest_chain_id     BIGINT       NOT NULL,
    user_address      TEXT         NOT NULL,
    fill_deadline     TIMESTAMPTZ  NOT NULL,
    status            order_status NOT NULL DEFAULT 'DETECTED',
    raw_order         JSONB        NOT NULL,
    winning_solver_id TEXT,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- Partial index for crash recovery: finding all non-terminal orders efficiently.
CREATE INDEX IF NOT EXISTS orders_active_status
    ON orders (status)
    WHERE status NOT IN ('SETTLED', 'AUCTION_EXPIRED', 'FILL_FAILED');
