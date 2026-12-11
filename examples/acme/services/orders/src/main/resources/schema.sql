CREATE TABLE IF NOT EXISTS orders (
    id         BIGSERIAL PRIMARY KEY,
    sku        VARCHAR(64)    NOT NULL,
    quantity   INT            NOT NULL,
    amount     NUMERIC(12, 2) NOT NULL,
    payment_id VARCHAR(64),
    status     VARCHAR(16)    NOT NULL,
    created_at TIMESTAMP      NOT NULL DEFAULT now()
);
