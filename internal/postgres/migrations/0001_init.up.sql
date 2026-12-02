-- Enum (UPPERCASE)
CREATE TYPE currency AS ENUM ('RUB', 'USD', 'EUR');
CREATE TYPE paymentstatus AS ENUM ('PENDING', 'SUCCEEDED', 'FAILED');
CREATE TYPE deliverystatus AS ENUM ('PENDING', 'SENT', 'FAILED');

-- payments
CREATE TABLE payments (
    id UUID PRIMARY KEY, amount NUMERIC(10,2) NOT NULL CHECK (amount > 0 AND amount <= 99999999.99),
    currency currency NOT NULL, status paymentstatus NOT NULL DEFAULT 'PENDING',
    description VARCHAR(255), metadata JSONB, idempotency_key VARCHAR(255) NOT NULL UNIQUE,
    request_hash VARCHAR(64), webhook_url VARCHAR NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ
);
CREATE UNIQUE INDEX ix_payments_idempotency_key ON payments (idempotency_key);
-- updated_at устанавливается приложением явно (в CompleteIfPending); БД-триггер не используется

-- outbox
CREATE TABLE outbox (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(), payload JSONB NOT NULL,
    topic VARCHAR(100) NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX ix_outbox_created_at ON outbox (created_at);

-- webhook_deliveries
CREATE TABLE webhook_deliveries (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(), payment_id UUID NOT NULL REFERENCES payments(id),
    url VARCHAR NOT NULL, payload JSONB NOT NULL, status deliverystatus NOT NULL DEFAULT 'PENDING',
    attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), sent_at TIMESTAMPTZ
);
CREATE INDEX ix_webhook_deliveries_payment_id ON webhook_deliveries (payment_id);
CREATE INDEX ix_webhook_deliveries_due ON webhook_deliveries (next_attempt_at) WHERE status = 'PENDING';

-- dead_letters
CREATE TABLE dead_letters (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(), queue VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL, error TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
