package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"payment-processing/internal/domain"
	"payment-processing/internal/repository"
)

// Outcome — исход обработки сообщения payments.new; consumer по нему
// действует: ack, републикация в payments.new.retry или nack без
// requeue (сообщение уходит в payments.new.dlq через DLX).
type Outcome string

const (
	// OutcomeAck — сообщение обработано (платёж завершён, уже в
	// терминальном состоянии или отсутствует): consumer делает ack.
	OutcomeAck Outcome = "ack"
	// OutcomeRetry — транзиентная ошибка БД: consumer републикует
	// сообщение в payments.new.retry (attempts=NextAttempts,
	// TTL=RetryAfter, persist) и ack'ит исходное.
	OutcomeRetry Outcome = "retry"
	// OutcomeDLQ — ретраи исчерпаны или ошибка не транзиентная:
	// consumer делает nack без requeue, сообщение попадает в
	// payments.new.dlq через DLX; DLQ-хендлер сохраняет его в
	// dead_letters.
	OutcomeDLQ Outcome = "dlq"
)

// Причины OutcomeAck.
const (
	// ReasonNotFound — платёж не найден.
	ReasonNotFound = "not found"
	// ReasonTerminal — платёж уже в терминальном состоянии.
	ReasonTerminal = "already terminal"
	// ReasonCompleted — платёж завершён этим обработчиком.
	ReasonCompleted = "completed"
	// ReasonDuplicate — платёж уже завершён конкурентным дублём.
	ReasonDuplicate = "duplicate"
)

// HandleResult — результат ProcessingService.Handle.
type HandleResult struct {
	Outcome      Outcome
	Reason       string        // OutcomeAck: одна из Reason*
	RetryAfter   time.Duration // OutcomeRetry: задержка перед повтором
	NextAttempts int           // OutcomeRetry: attempts для повтора
}

// ProcessingService — обработка сообщения payments.new (спецификация
// §6): короткое чтение платежа без блокировки, эмуляция платёжного
// шлюза ВНЕ транзакций БД и атомарное завершение платежа
// (CompleteIfPending). Ретраи — через републикацию в payments.new.retry
// (OutcomeRetry), исчерпанные — в DLQ (OutcomeDLQ).
type ProcessingService struct {
	repo repository.PaymentRepository

	maxRetries   int
	retryInitial time.Duration
	retryMax     time.Duration
	log          *slog.Logger

	// Эмуляция шлюза вынесена в функции: в продакшене — случайная
	// задержка 2–5 с и 90% успеха, при тестировании подменяются.
	GatewayDelay    func() time.Duration
	GatewaySucceeds func() bool
}

// NewProcessingService возвращает ProcessingService. maxRetries —
// PROCESSING_MAX_RETRIES, retryInitial/retryMax —
// PROCESSING_RETRY_INITIAL_SECONDS / PROCESSING_RETRY_MAX_SECONDS.
func NewProcessingService(repo repository.PaymentRepository, maxRetries int, retryInitial, retryMax time.Duration, log *slog.Logger) *ProcessingService {
	return &ProcessingService{
		repo:            repo,
		maxRetries:      maxRetries,
		retryInitial:    retryInitial,
		retryMax:        retryMax,
		log:             log,
		GatewayDelay:    defaultGatewayDelay,
		GatewaySucceeds: defaultGatewaySucceeds,
	}
}

// defaultGatewayDelay — задержка эмуляции шлюза: равномерно 2–5 секунд
// (random.uniform(2, 5) в эталоне).
func defaultGatewayDelay() time.Duration {
	return time.Duration((2.0 + rand.Float64()*3.0) * float64(time.Second))
}

// defaultGatewaySucceeds — исход эмуляции шлюза: успех с вероятностью 90%.
func defaultGatewaySucceeds() bool {
	return rand.Float64() < 0.9
}

// IsTransientDBError — транзиентная ли ошибка хранилища, то есть такая,
// при которой повтор может завершиться успехом (спецификация §6:
// connection/op errors):
//   - тайм-аут операции (включая исчерпание ожидания пула соединений —
//     pgxpool ждёт по ctx);
//   - ошибка установления соединения (*pgconn.ConnectError);
//   - ошибки уровня сети (обрыв соединения, тайм-аут, хост недоступен,
//     включая закрытое соединение — «use of closed network connection»
//     это net.OpError);
//   - неожиданный конец потока (io.EOF / io.ErrUnexpectedEOF);
//   - ошибки сервера с SQLSTATE-классом 08 (connection exception);
//   - 40001 (serialization failure) и 40P01 (deadlock detected):
//     повтор после коммита конфликтующей транзакции обычно
//     завершается успехом. Эталон не ловит их (сообщение уходит в
//     DLQ) — осознанное улучшение, зафиксировано в README.
//
// Прочие ошибки SQLSTATE со стороны сервера (ограничения и т.п.)
// транзиентными не считаются и уходят в DLQ напрямую.
func IsTransientDBError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	if len(pgErr.Code) >= 2 && pgErr.Code[:2] == "08" {
		return true
	}
	return pgErr.Code == "40001" || pgErr.Code == "40P01"
}

// Handle обрабатывает одно сообщение payments.new (спецификация §6):
//
//  1. чтение платежа без блокировки: не найден — ack (ReasonNotFound),
//     терминальный статус — ack (ReasonTerminal);
//  2. эмуляция шлюза вне транзакций БД (задержка и успех — функции
//     GatewayDelay/GatewaySucceeds);
//  3. CompleteIfPending: успех — ack (ReasonCompleted),
//     domain.ErrAlreadyCompleted (конкурентный дубль) — ack
//     (ReasonDuplicate), domain.ErrPaymentNotFound (дефенсивная
//     ветка: платежи не удаляются) — ack (ReasonNotFound);
//  4. транзиентная ошибка БД: attempts >= maxRetries — OutcomeDLQ,
//     иначе OutcomeRetry с backoff min(retryInitial*2^attempts,
//     retryMax) и attempts+1; не-транзиентная ошибка — сразу
//     OutcomeDLQ (как в эталоне: неперехваченное исключение → nack
//     без requeue → DLQ).
//
// Второе значение — ошибка только при отзыве ctx (consumer сам
// решает, обычно — requeue); обработка ошибки хранилища выражается
// исходом в первом значении.
func (s *ProcessingService) Handle(ctx context.Context, paymentID uuid.UUID, attempts int) (*HandleResult, error) {
	payment, err := s.repo.GetByID(ctx, paymentID)
	if err != nil {
		if errors.Is(err, domain.ErrPaymentNotFound) {
			s.log.Error("Payment not found, acknowledging message", "payment_id", paymentID)
			return &HandleResult{Outcome: OutcomeAck, Reason: ReasonNotFound}, nil
		}
		return s.handleStorageError(ctx, paymentID, attempts, err)
	}

	if payment.Status.IsTerminal() {
		s.log.Info("Payment already in terminal state, webhook already scheduled",
			"payment_id", paymentID, "current_status", payment.Status)
		return &HandleResult{Outcome: OutcomeAck, Reason: ReasonTerminal}, nil
	}

	s.log.Info("Payment processing started",
		"payment_id", paymentID, "current_status", payment.Status)

	delay := s.GatewayDelay()
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	newStatus := domain.PaymentStatusFailed
	if s.GatewaySucceeds() {
		newStatus = domain.PaymentStatusSucceeded
	}
	s.log.Info("Payment processing completed",
		"payment_id", paymentID, "result", newStatus, "processing_time_s", roundTo2(delay.Seconds()))

	if _, err = s.repo.CompleteIfPending(ctx, paymentID, newStatus); err != nil {
		switch {
		case errors.Is(err, domain.ErrAlreadyCompleted):
			s.log.Info("Payment completed by another processor, acknowledging message",
				"payment_id", paymentID)
			return &HandleResult{Outcome: OutcomeAck, Reason: ReasonDuplicate}, nil
		case errors.Is(err, domain.ErrPaymentNotFound):
			// Дефенсивная ветка: платежи не удаляются и платёж прочитан
			// выше, на практике недостижима.
			s.log.Warn("Payment disappeared before completion, acknowledging message",
				"payment_id", paymentID)
			return &HandleResult{Outcome: OutcomeAck, Reason: ReasonNotFound}, nil
		default:
			return s.handleStorageError(ctx, paymentID, attempts, err)
		}
	}

	return &HandleResult{Outcome: OutcomeAck, Reason: ReasonCompleted}, nil
}

// handleStorageError — классификация ошибки хранилища. Отзыв ctx
// означает остановку consumer'а: решение о requeue за consumer'ом.
// Транзиентная ошибка — retry/DLQ по attempts; не-транзиентная —
// сразу DLQ.
func (s *ProcessingService) handleStorageError(ctx context.Context, paymentID uuid.UUID, attempts int, err error) (*HandleResult, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if !IsTransientDBError(err) {
		s.log.Error("Payment processing failed, moving to DLQ",
			"payment_id", paymentID, "attempts", attempts, "error", err)
		return &HandleResult{Outcome: OutcomeDLQ}, nil
	}
	if attempts >= s.maxRetries {
		s.log.Error("Payment processing failed after max retries, moving to DLQ",
			"payment_id", paymentID, "attempts", attempts, "error", err)
		return &HandleResult{Outcome: OutcomeDLQ}, nil
	}
	backoff := s.retryBackoff(attempts)
	s.log.Warn("Transient database error, rescheduling payment processing",
		"payment_id", paymentID, "attempts", attempts+1, "backoff_seconds", backoff.Seconds(), "error", err)
	return &HandleResult{Outcome: OutcomeRetry, RetryAfter: backoff, NextAttempts: attempts + 1}, nil
}

// retryBackoff — задержка ретрая: точная формула спецификации
// min(retryInitial * 2^attempts, retryMax) (attempts — до инкремента).
//
// Переполнение time.Duration (int64-наносекунды) исключено: прямое
// вычисление 2^attempts вышло бы за int64, поэтому удваиваем итеративно
// и останавливаемся, как только следующий шаг гарантированно превышает
// retryMax (backoff > retryMax/2) — с этого шага min() даёт retryMax.
func (s *ProcessingService) retryBackoff(attempts int) time.Duration {
	backoff := s.retryInitial
	for i := 0; i < attempts; i++ {
		if backoff > s.retryMax/2 {
			return s.retryMax
		}
		backoff *= 2
	}
	return min(backoff, s.retryMax)
}

// roundTo2 — округление до двух знаков после точки (лог-атрибут
// processing_time_s, как в эталоне).
func roundTo2(f float64) float64 {
	return math.Round(f*100) / 100
}
