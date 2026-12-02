// Package repository — интерфейсы слоя хранения процессинга платежей.
//
// Реализация — в internal/postgres. Каждый метод — своя короткая
// транзакция, если в док-комментарии метода не указано иное (например,
// батч RelayBatch). Ошибки домена — сентинели internal/domain, обёртываются
// через %w и проверяются через errors.Is.
package repository

import (
	"context"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
)

// PaymentRepository — хранилище платежей (таблица payments) с
// транзакционной записью в outbox.
type PaymentRepository interface {
	// CreateWithOutbox атомарно пишет платёж и запись outbox в одной
	// транзакции (Transactional Outbox): оба INSERT либо коммитятся
	// вместе, либо откатываются вместе, поэтому сбой брокера не может
	// привести к потере платежа. Конфликт по уникальному индексу
	// ix_payments_idempotency_key — откат и domain.ErrIdempotencyKeyTaken.
	CreateWithOutbox(ctx context.Context, payment *domain.Payment, outbox *domain.Outbox) error

	// GetByID читает платёж по первичному ключу без блокировки
	// (обычный SELECT, короткая операция). Отсутствующая запись —
	// domain.ErrPaymentNotFound.
	GetByID(ctx context.Context, id uuid.UUID) (*domain.Payment, error)

	// GetByIdempotencyKey читает платёж по Idempotency-Key без блокировки
	// (обычный SELECT, короткая операция). Отсутствующая запись —
	// domain.ErrPaymentNotFound.
	GetByIdempotencyKey(ctx context.Context, key string) (*domain.Payment, error)

	// CompleteIfPending атомарно завершает ожидающий платёж в одной
	// транзакции: SELECT ... FOR UPDATE по PK (блокирует строку), затем
	// UPDATE status/processed_at/updated_at (updated_at — тем же
	// значением, что в payload вебхука) и INSERT строки
	// webhook_deliveries; один commit в конце. Возвращает платёж с
	// обновлённым статусом и временными метками.
	//
	// Если записи нет — domain.ErrPaymentNotFound. Если платёж завершён
	// конкурентным дублем (статус != PENDING) — domain.ErrAlreadyCompleted;
	// в обоих случаях запись не изменяется и commit не выполняется.
	CompleteIfPending(ctx context.Context, id uuid.UUID, status domain.PaymentStatus) (*domain.Payment, error)
}
