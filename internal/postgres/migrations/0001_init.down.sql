-- Обратная миграция: сначала таблицы (с учётом FK webhook_deliveries -> payments),
-- затем enum-типы.
DROP TABLE IF EXISTS dead_letters;
DROP TABLE IF EXISTS webhook_deliveries;
DROP TABLE IF EXISTS outbox;
DROP TABLE IF EXISTS payments;

DROP TYPE IF EXISTS deliverystatus;
DROP TYPE IF EXISTS paymentstatus;
DROP TYPE IF EXISTS currency;
