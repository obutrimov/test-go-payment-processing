package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
)

// slowRepoFake — PaymentRepository, «вешающийся» в CompleteIfPending
// (ждёт отзыва ctx): проверка per-op таймаута.
type slowRepoFake struct{}

func (slowRepoFake) CreateWithOutbox(context.Context, *domain.Payment, *domain.Outbox) error {
	return nil
}

func (slowRepoFake) GetByID(context.Context, uuid.UUID) (*domain.Payment, error) {
	return nil, nil
}

func (slowRepoFake) GetByIdempotencyKey(context.Context, string) (*domain.Payment, error) {
	return nil, nil
}

func (slowRepoFake) CompleteIfPending(ctx context.Context, _ uuid.UUID, _ domain.PaymentStatus) (*domain.Payment, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(5 * time.Second):
		return nil, nil
	}
}

// TestTimeoutPaymentRepo — CompleteIfPending с таймаутом отдельной
// операции (DB_OPERATION_TIMEOUT_SECONDS): повесившаяся операция
// прерывается context.DeadlineExceeded за конечное время — consumer
// ретраит её как транзиентную.
func TestTimeoutPaymentRepo(t *testing.T) {
	r := timeoutPaymentRepo{inner: slowRepoFake{}, timeout: 50 * time.Millisecond}

	start := time.Now()
	_, err := r.CompleteIfPending(context.Background(), uuid.New(), domain.PaymentStatusSucceeded)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CompleteIfPending = %v, ожидаю context.DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Errorf("операция с таймаутом 50ms заняла %s, ожидаю < 1s", elapsed)
	}
}
