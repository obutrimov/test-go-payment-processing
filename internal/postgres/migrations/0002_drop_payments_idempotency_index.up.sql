-- Колонка payments.idempotency_key уже UNIQUE (0001): отдельный индекс
-- ix_payments_idempotency_key дублирует индекс ограничения и зря ест
-- место и время записи.
DROP INDEX ix_payments_idempotency_key;
