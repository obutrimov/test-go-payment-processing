CREATE UNIQUE INDEX ix_payments_idempotency_key ON payments (idempotency_key);
