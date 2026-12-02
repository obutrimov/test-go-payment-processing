package main

import (
	"context"
	"time"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
	"payment-processing/internal/repository"
)

// withOpTimeout — таймаут отдельной операции БД
// (DB_OPERATION_TIMEOUT_SECONDS): повесившаяся на локе/медленном
// запросе операция прерывается и consumer ретраит её как
// транзиентную (DeadlineExceeded). timeout <= 0 — без таймаута.
func withOpTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// timeoutPaymentRepo — repository.PaymentRepository с таймаутом
// отдельной операции для CompleteIfPending (единственная долгая
// транзакция consumer); прочие операции — пропуск.
type timeoutPaymentRepo struct {
	inner   repository.PaymentRepository
	timeout time.Duration
}

func (r timeoutPaymentRepo) CreateWithOutbox(ctx context.Context, p *domain.Payment, o *domain.Outbox) error {
	return r.inner.CreateWithOutbox(ctx, p, o)
}

func (r timeoutPaymentRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.Payment, error) {
	return r.inner.GetByID(ctx, id)
}

func (r timeoutPaymentRepo) GetByIdempotencyKey(ctx context.Context, key string) (*domain.Payment, error) {
	return r.inner.GetByIdempotencyKey(ctx, key)
}

func (r timeoutPaymentRepo) CompleteIfPending(ctx context.Context, id uuid.UUID, status domain.PaymentStatus) (*domain.Payment, error) {
	ctx, cancel := withOpTimeout(ctx, r.timeout)
	defer cancel()
	return r.inner.CompleteIfPending(ctx, id, status)
}

// timeoutDeadLetterRepo — repository.DeadLetterRepository с таймаутом
// отдельной операции для Save.
type timeoutDeadLetterRepo struct {
	inner   repository.DeadLetterRepository
	timeout time.Duration
}

func (r timeoutDeadLetterRepo) Save(ctx context.Context, queue string, payload []byte, errMsg string) error {
	ctx, cancel := withOpTimeout(ctx, r.timeout)
	defer cancel()
	return r.inner.Save(ctx, queue, payload, errMsg)
}
