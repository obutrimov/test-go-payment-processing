package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"payment-processing/internal/domain"
)

// fakeNetError — детерминированная ошибка уровня сети (net.Error)
// для проверки IsTransientDBError.
type fakeNetError struct{ msg string }

func (e fakeNetError) Error() string   { return e.msg }
func (e fakeNetError) Timeout() bool   { return false }
func (e fakeNetError) Temporary() bool { return true }

// processingRepoFake — fake-реализация repository.PaymentRepository
// для ProcessingService.
type processingRepoFake struct {
	mu            sync.Mutex
	payment       *domain.Payment
	getErr        error
	completeErr   error
	completeCalls []completeCall
}

func (f *processingRepoFake) CreateWithOutbox(_ context.Context, _ *domain.Payment, _ *domain.Outbox) error {
	return nil
}

func (f *processingRepoFake) GetByID(_ context.Context, _ uuid.UUID) (*domain.Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.payment, nil
}

func (f *processingRepoFake) GetByIdempotencyKey(_ context.Context, _ string) (*domain.Payment, error) {
	return f.payment, nil
}

func (f *processingRepoFake) CompleteIfPending(_ context.Context, id uuid.UUID, status domain.PaymentStatus) (*domain.Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completeCalls = append(f.completeCalls, completeCall{id: id, status: status})
	if f.completeErr != nil {
		return nil, f.completeErr
	}
	return f.payment, nil
}

const (
	testMaxRetries   = 3 // PROCESSING_MAX_RETRIES
	testRetryInitial = 5 * time.Second
	testRetryMax     = 60 * time.Second
	testPaymentID    = "33333333-3333-3333-3333-333333333333"
)

// newTestProcessingService — сервис с константами из спецификации и
// детерминированной эмуляцией шлюза (задержка 0, успех — по flag).
func newTestProcessingService(repo *processingRepoFake, succeed bool) *ProcessingService {
	svc := NewProcessingService(repo, testMaxRetries, testRetryInitial, testRetryMax, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.GatewayDelay = func() time.Duration { return 0 }
	svc.GatewaySucceeds = func() bool { return succeed }
	return svc
}

func pendingPayment() *domain.Payment {
	return &domain.Payment{
		ID:     uuid.MustParse(testPaymentID),
		Amount: "1500.50",
		Status: domain.PaymentStatusPending,
	}
}

func TestHandle(t *testing.T) {
	id := uuid.MustParse(testPaymentID)

	t.Run("платёж не найден — ack", func(t *testing.T) {
		repo := &processingRepoFake{getErr: domain.ErrPaymentNotFound}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeAck || res.Reason != ReasonNotFound {
			t.Fatalf("результат = %+v, ожидаю ack/%s", res, ReasonNotFound)
		}
		if len(repo.completeCalls) != 0 {
			t.Errorf("CompleteIfPending вызван %d раз", len(repo.completeCalls))
		}
	})

	t.Run("терминальный статус — ack без эмуляции шлюза", func(t *testing.T) {
		p := pendingPayment()
		p.Status = domain.PaymentStatusSucceeded
		repo := &processingRepoFake{payment: p}
		var gatewayCalls int
		svc := NewProcessingService(repo, testMaxRetries, testRetryInitial, testRetryMax, slog.New(slog.NewTextHandler(io.Discard, nil)))
		svc.GatewayDelay = func() time.Duration { return 0 }
		svc.GatewaySucceeds = func() bool { gatewayCalls++; return true }

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeAck || res.Reason != ReasonTerminal {
			t.Fatalf("результат = %+v, ожидаю ack/%s", res, ReasonTerminal)
		}
		if gatewayCalls != 0 {
			t.Errorf("эмуляция шлюза вызвана %d раз при терминальном статусе", gatewayCalls)
		}
		if len(repo.completeCalls) != 0 {
			t.Errorf("CompleteIfPending вызван %d раз", len(repo.completeCalls))
		}
	})

	t.Run("pending + успех шлюза — complete SUCCEEDED, ack", func(t *testing.T) {
		repo := &processingRepoFake{payment: pendingPayment()}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeAck || res.Reason != ReasonCompleted {
			t.Fatalf("результат = %+v, ожидаю ack/%s", res, ReasonCompleted)
		}
		if len(repo.completeCalls) != 1 || repo.completeCalls[0].id != id || repo.completeCalls[0].status != domain.PaymentStatusSucceeded {
			t.Fatalf("CompleteIfPending вызовы = %+v, ожидаю один вызов SUCCEEDED", repo.completeCalls)
		}
	})

	t.Run("pending + неуспех шлюза — complete FAILED, ack", func(t *testing.T) {
		repo := &processingRepoFake{payment: pendingPayment()}
		svc := newTestProcessingService(repo, false)

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeAck || res.Reason != ReasonCompleted {
			t.Fatalf("результат = %+v, ожидаю ack/%s", res, ReasonCompleted)
		}
		if len(repo.completeCalls) != 1 || repo.completeCalls[0].status != domain.PaymentStatusFailed {
			t.Fatalf("CompleteIfPending вызовы = %+v, ожидаю один вызов FAILED", repo.completeCalls)
		}
	})

	t.Run("конкурентный дубль — ErrAlreadyCompleted, ack", func(t *testing.T) {
		repo := &processingRepoFake{payment: pendingPayment(), completeErr: domain.ErrAlreadyCompleted}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeAck || res.Reason != ReasonDuplicate {
			t.Fatalf("результат = %+v, ожидаю ack/%s", res, ReasonDuplicate)
		}
	})

	t.Run("платёж исчез до завершения — ack (дефенсивная ветка)", func(t *testing.T) {
		repo := &processingRepoFake{payment: pendingPayment(), completeErr: domain.ErrPaymentNotFound}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeAck || res.Reason != ReasonNotFound {
			t.Fatalf("результат = %+v, ожидаю ack/%s", res, ReasonNotFound)
		}
	})
}

func TestHandleTransientError(t *testing.T) {
	id := uuid.MustParse(testPaymentID)

	t.Run("retry с backoff min(5*2^n, 60) и attempts+1", func(t *testing.T) {
		cases := []struct {
			attempts    int
			wantBackoff time.Duration
			wantNext    int
		}{
			{0, 5 * time.Second, 1},
			{1, 10 * time.Second, 2},
			{2, 20 * time.Second, 3},
		}
		for _, tc := range cases {
			t.Run(fmt.Sprintf("attempts=%d", tc.attempts), func(t *testing.T) {
				repo := &processingRepoFake{payment: pendingPayment(), completeErr: fakeNetError{msg: "connection reset by peer"}}
				svc := newTestProcessingService(repo, true)

				res, err := svc.Handle(context.Background(), id, tc.attempts)
				if err != nil {
					t.Fatalf("Handle вернул ошибку: %v", err)
				}
				if res.Outcome != OutcomeRetry {
					t.Fatalf("Outcome = %s, ожидаю retry", res.Outcome)
				}
				if res.RetryAfter != tc.wantBackoff {
					t.Errorf("RetryAfter = %s, ожидаю %s", res.RetryAfter, tc.wantBackoff)
				}
				if res.NextAttempts != tc.wantNext {
					t.Errorf("NextAttempts = %d, ожидаю %d", res.NextAttempts, tc.wantNext)
				}
			})
		}
	})

	t.Run("backoff 10/20/40/60/60 — точная формула min(5*2^n, 60)", func(t *testing.T) {
		// maxRetries=10, чтобы attempts 3–5 ещё не уходили в DLQ.
		repo := &processingRepoFake{payment: pendingPayment(), completeErr: fakeNetError{msg: "connection reset by peer"}}
		svc := NewProcessingService(repo, 10, testRetryInitial, testRetryMax, slog.New(slog.NewTextHandler(io.Discard, nil)))
		svc.GatewayDelay = func() time.Duration { return 0 }
		svc.GatewaySucceeds = func() bool { return true }

		wants := []time.Duration{
			10 * time.Second,
			20 * time.Second,
			40 * time.Second,
			60 * time.Second,
			60 * time.Second,
		}
		for attempts := 1; attempts <= 5; attempts++ {
			res, err := svc.Handle(context.Background(), id, attempts)
			if err != nil {
				t.Fatalf("Handle вернул ошибку: %v", err)
			}
			if res.Outcome != OutcomeRetry {
				t.Fatalf("attempts=%d: Outcome = %s, ожидаю retry", attempts, res.Outcome)
			}
			if res.RetryAfter != wants[attempts-1] {
				t.Errorf("attempts=%d: RetryAfter = %s, ожидаю %s", attempts, res.RetryAfter, wants[attempts-1])
			}
			if res.NextAttempts != attempts+1 {
				t.Errorf("attempts=%d: NextAttempts = %d, ожидаю %d", attempts, res.NextAttempts, attempts+1)
			}
		}
	})

	t.Run("обёрнутая транзиентная ошибка тоже признаётся", func(t *testing.T) {
		repo := &processingRepoFake{payment: pendingPayment(), completeErr: fmt.Errorf("db pool: %w", fakeNetError{msg: "i/o timeout"})}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeRetry || res.RetryAfter != 5*time.Second || res.NextAttempts != 1 {
			t.Fatalf("результат = %+v, ожидаю retry 5s attempts=1", res)
		}
	})

	t.Run("тайм-аут операции (DeadlineExceeded) — транзиентная", func(t *testing.T) {
		repo := &processingRepoFake{getErr: context.DeadlineExceeded}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(context.Background(), id, 1)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeRetry || res.RetryAfter != 10*time.Second || res.NextAttempts != 2 {
			t.Fatalf("результат = %+v, ожидаю retry 10s attempts=2", res)
		}
	})
}

func TestHandleErrorOutcomes(t *testing.T) {
	id := uuid.MustParse(testPaymentID)

	t.Run("attempts >= maxRetries — DLQ", func(t *testing.T) {
		for _, attempts := range []int{testMaxRetries, testMaxRetries + 1} {
			t.Run(fmt.Sprintf("attempts=%d", attempts), func(t *testing.T) {
				repo := &processingRepoFake{payment: pendingPayment(), completeErr: fakeNetError{msg: "connection reset by peer"}}
				svc := newTestProcessingService(repo, true)

				res, err := svc.Handle(context.Background(), id, attempts)
				if err != nil {
					t.Fatalf("Handle вернул ошибку: %v", err)
				}
				if res.Outcome != OutcomeDLQ {
					t.Fatalf("Outcome = %s, ожидаю dlq", res.Outcome)
				}
			})
		}
	})

	t.Run("не-транзиентная ошибка — сразу DLQ", func(t *testing.T) {
		repo := &processingRepoFake{payment: pendingPayment(), completeErr: errors.New("unique constraint violation")}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("Handle вернул ошибку: %v", err)
		}
		if res.Outcome != OutcomeDLQ {
			t.Fatalf("Outcome = %s, ожидаю dlq", res.Outcome)
		}
	})
}

func TestHandleContextCancelled(t *testing.T) {
	id := uuid.MustParse(testPaymentID)

	t.Run("отмена во время ожидания шлюза — ctx.Err", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		repo := &processingRepoFake{payment: pendingPayment()}
		svc := newTestProcessingService(repo, true)
		svc.GatewayDelay = func() time.Duration { return time.Hour }

		res, err := svc.Handle(ctx, id, 0)
		if res != nil {
			t.Fatalf("результат = %+v, ожидаю nil", res)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ошибка = %v, ожидаю context.Canceled", err)
		}
		if len(repo.completeCalls) != 0 {
			t.Errorf("CompleteIfPending вызван %d раз после отмены", len(repo.completeCalls))
		}
	})

	t.Run("отмена + ошибка хранилища — ctx.Err имеет приоритет", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		repo := &processingRepoFake{getErr: fakeNetError{msg: "connection reset by peer"}}
		svc := newTestProcessingService(repo, true)

		res, err := svc.Handle(ctx, id, 0)
		if res != nil {
			t.Fatalf("результат = %+v, ожидаю nil", res)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ошибка = %v, ожидаю context.Canceled", err)
		}
	})
}

// Точная формула спецификации: min(retryInitial * 2^attempts, retryMax)
// и защита от переполнения time.Duration.
func TestRetryBackoff(t *testing.T) {
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("initial=5s max=60s: 5/10/20/40/60/60", func(t *testing.T) {
		svc := NewProcessingService(nil, testMaxRetries, testRetryInitial, testRetryMax, discard)
		cases := []struct {
			attempts int
			want     time.Duration
		}{
			{0, 5 * time.Second},
			{1, 10 * time.Second},
			{2, 20 * time.Second},
			{3, 40 * time.Second},
			{4, 60 * time.Second},
			{5, 60 * time.Second},
			{10, 60 * time.Second},
		}
		for _, tc := range cases {
			if got := svc.retryBackoff(tc.attempts); got != tc.want {
				t.Errorf("retryBackoff(%d) = %s, ожидаю %s", tc.attempts, got, tc.want)
			}
		}
	})

	t.Run("защита от переполнения Duration", func(t *testing.T) {
		// 1s * 2^200 не представляется в int64-наносекундах: результат
		// обязан насыщаться до max, а не переполняться.
		svc := NewProcessingService(nil, testMaxRetries, time.Second, time.Hour, discard)
		if got := svc.retryBackoff(200); got != time.Hour {
			t.Errorf("retryBackoff(200) = %s, ожидаю %s", got, time.Hour)
		}
		if got := svc.retryBackoff(100000); got != time.Hour {
			t.Errorf("retryBackoff(100000) = %s, ожидаю %s", got, time.Hour)
		}
	})
}

// Проверка самой классификации: IsTransientDBError.
func TestIsTransientDBError(t *testing.T) {
	// testWrapError — обёртка, не вызывающая Error() внутренней ошибки
	// (ConnectError с nil-причиной паникует в Error()).
	testWrapError := func(err error) error {
		return fmt.Errorf("wrapped: %s", "inner") // статичный текст
	}
	_ = testWrapError

	connectErr := &pgconn.ConnectError{Config: &pgconn.Config{}}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"DeadlineExceeded", context.DeadlineExceeded, true},
		{"DeadlineExceeded в обёртке", fmt.Errorf("op: %w", context.DeadlineExceeded), true},
		{"net.Error", fakeNetError{msg: "reset"}, true},
		{"net.Error в обёртке", fmt.Errorf("dial: %w", fakeNetError{msg: "timeout"}), true},
		{"io.EOF", io.EOF, true},
		{"io.ErrUnexpectedEOF в обёртке", fmt.Errorf("read: %w", io.ErrUnexpectedEOF), true},
		{"закрытое соединение (net.OpError)", &net.OpError{Op: "read", Err: errors.New("use of closed network connection")}, true},
		{"pgconn.PgError класс 08 (connection exception)", &pgconn.PgError{Severity: "FATAL", Code: "08000", Message: "connection does not exist"}, true},
		{"pgconn.PgError класс 08 в обёртке", fmt.Errorf("query: %w", &pgconn.PgError{Code: "08003", Message: "connection failure"}), true},
		{"pgconn.PgError 40001 (serialization failure) — транзиентная", &pgconn.PgError{Code: "40001", Message: "serialization failure"}, true},
		{"pgconn.PgError 40P01 (deadlock) — транзиентная", &pgconn.PgError{Code: "40P01", Message: "deadlock detected"}, true},
		{"pgconn.PgError 40001 в обёртке — транзиентная", fmt.Errorf("query: %w", &pgconn.PgError{Code: "40001", Message: "could not serialize access"}), true},
		{"pgconn.PgError класс 40 прочий (не 40001/40P01) — не транзиентная", &pgconn.PgError{Code: "40000", Message: "feature not supported"}, false},
		{"pgconn.PgError класс 23 (constraint) — не транзиентная", &pgconn.PgError{Code: "23505", Message: "duplicate key value"}, false},
		{"pgconn.ConnectError", connectErr, true},
		{"pgconn.ConnectError в обёртке", wrappedErr{connectErr}, true},
		{"обычная ошибка", errors.New("boom"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsTransientDBError(tc.err); got != tc.want {
				t.Fatalf("IsTransientDBError(%s) = %v, ожидаю %v", tc.name, got, tc.want)
			}
		})
	}
}

// wrappedErr — ошибка-обёртка с Unwrap и статичным текстом.
type wrappedErr struct{ err error }

func (w wrappedErr) Error() string { return "wrapped" }
func (w wrappedErr) Unwrap() error { return w.err }

var _ net.Error = fakeNetError{}
