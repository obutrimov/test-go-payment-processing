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
// запросе операция прерывается и цикл ретраит итерацию.
// timeout <= 0 — без таймаута.
func withOpTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// timeoutOutboxRepo — repository.OutboxRepository с таймаутом
// отдельной операции для RelayBatch; publish-колбэк получает тот же
// ограниченный ctx.
type timeoutOutboxRepo struct {
	inner   repository.OutboxRepository
	timeout time.Duration
}

func (r timeoutOutboxRepo) RelayBatch(ctx context.Context, limit int, publish func(ctx context.Context, topic string, payload []byte) error) (int, error) {
	ctx, cancel := withOpTimeout(ctx, r.timeout)
	defer cancel()
	return r.inner.RelayBatch(ctx, limit, publish)
}

// timeoutWebhookRepo — repository.WebhookDeliveryRepository с
// таймаутом отдельной операции для FetchDue/MarkSent/RecordFailure.
type timeoutWebhookRepo struct {
	inner   repository.WebhookDeliveryRepository
	timeout time.Duration
}

func (r timeoutWebhookRepo) FetchDue(ctx context.Context, limit int) ([]domain.WebhookDelivery, error) {
	ctx, cancel := withOpTimeout(ctx, r.timeout)
	defer cancel()
	return r.inner.FetchDue(ctx, limit)
}

func (r timeoutWebhookRepo) MarkSent(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := withOpTimeout(ctx, r.timeout)
	defer cancel()
	return r.inner.MarkSent(ctx, id)
}

func (r timeoutWebhookRepo) RecordFailure(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := withOpTimeout(ctx, r.timeout)
	defer cancel()
	return r.inner.RecordFailure(ctx, id)
}
