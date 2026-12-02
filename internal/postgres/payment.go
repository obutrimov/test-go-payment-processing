// Package postgres — реализации интерфейсов internal/repository на
// PostgreSQL (pgx/v5, pgxpool) и миграции схемы (golang-migrate v4,
// SQL-файлы встроены через go:embed в internal/postgres/migrations).
//
// Все временные метки — UTC. Enum-значения в БД хранятся UPPERCASE и
// маппятся на типы домена (domain.PaymentStatus, domain.Currency,
// domain.DeliveryStatus) на границе этого пакета. Нарушение уникальных
// индексов (SQLSTATE 23505) маппятся на сентинель-ошибки домена. Каждая
// операция принимает ctx и использует его во всех вызовах БД.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"payment-processing/internal/domain"
	"payment-processing/internal/repository"
)

// paymentColumns — проекция всех колонок payments для выборки.
// Порядок соответствует сканированию в scanPayment.
const paymentColumns = `id, amount, currency, status, description, metadata, idempotency_key, ` +
	`request_hash, webhook_url, created_at, updated_at, processed_at`

type paymentRepo struct {
	pool *pgxpool.Pool
}

// NewPaymentRepository возвращает реализацию repository.PaymentRepository.
func NewPaymentRepository(pool *pgxpool.Pool) repository.PaymentRepository {
	return &paymentRepo{pool: pool}
}

// scanPayment декодирует строку payments в domain.Payment. Пустые
// (NULL) колонки — nil-значения полей: pgx сканирует NULL в
// *string/*time.Time как nil, в JSONB (именнованный []byte) — nil-срез.
func scanPayment(row pgx.Row) (*domain.Payment, error) {
	var (
		p        domain.Payment
		amount   string
		currency string
		status   string
	)
	if err := row.Scan(&p.ID, &amount, &currency, &status, &p.Description,
		&p.Metadata, &p.IdempotencyKey, &p.RequestHash, &p.WebhookURL,
		&p.CreatedAt, &p.UpdatedAt, &p.ProcessedAt); err != nil {
		return nil, err
	}
	p.Amount = amount
	p.Currency = domain.Currency(currency)
	p.Status = domain.PaymentStatus(status)
	return &p, nil
}

// CreateWithOutbox пишет платёж и запись outbox в одной транзакции
// (Transactional Outbox): оба INSERT либо коммитятся вместе, либо
// откатываются вместе, поэтому сбой брокера не приводит к потере
// платежа. Конфликт по уникальному индексу ix_payments_idempotency_key
// (SQLSTATE 23505) — откат и domain.ErrIdempotencyKeyTaken.
func (r *paymentRepo) CreateWithOutbox(ctx context.Context, payment *domain.Payment, outbox *domain.Outbox) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("create payment: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op после Commit

	var metadata any
	if len(payment.Metadata) > 0 {
		metadata = []byte(payment.Metadata)
	}

	// RETURNING подставляет в struct значения колонок по умолчанию
	// (created_at/updated_at из NOW() БД) — аналог session.refresh
	// эталона: API-ответ 202 отдаёт created_at, сгенерированный БД.
	err = tx.QueryRow(ctx, `
		INSERT INTO payments (id, amount, currency, status, description, metadata,
		                      idempotency_key, request_hash, webhook_url)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING created_at, updated_at`,
		payment.ID, payment.Amount, payment.Currency, payment.Status,
		payment.Description, metadata, payment.IdempotencyKey,
		payment.RequestHash, payment.WebhookURL).Scan(&payment.CreatedAt, &payment.UpdatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgerrcode.UniqueViolation {
			return domain.ErrIdempotencyKeyTaken
		}
		return fmt.Errorf("create payment: insert payment: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (id, payload, topic)
		VALUES ($1, $2, $3)`, outbox.ID, outbox.Payload, outbox.Topic)
	if err != nil {
		return fmt.Errorf("create payment: insert outbox: %w", err)
	}

	return tx.Commit(ctx)
}

// GetByID читает платёж по первичному ключу обычным SELECT без
// блокировки (короткая операция). Отсутствующая запись —
// domain.ErrPaymentNotFound.
func (r *paymentRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.Payment, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT `+paymentColumns+`
		FROM payments
		WHERE id = $1`, id)
	return getPayment(row)
}

// GetByIdempotencyKey читает платёж по Idempotency-Key обычным SELECT
// без блокировки (короткая операция). Отсутствующая запись —
// domain.ErrPaymentNotFound.
func (r *paymentRepo) GetByIdempotencyKey(ctx context.Context, key string) (*domain.Payment, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT `+paymentColumns+`
		FROM payments
		WHERE idempotency_key = $1`, key)
	return getPayment(row)
}

// getPayment сканирует результат выборки платежа, маппя pgx.ErrNoRows
// на domain.ErrPaymentNotFound.
func getPayment(row pgx.Row) (*domain.Payment, error) {
	p, err := scanPayment(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrPaymentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get payment: %w", err)
	}
	return p, nil
}

// CompleteIfPending атомарно завершает ожидающий платёж в одной
// транзакции: SELECT ... FOR UPDATE по PK блокирует строку, затем
// UPDATE status/processed_at/updated_at (now — единое значение и для
// колонок, и для payload вебхука) и INSERT строки webhook_deliveries
// (PENDING, attempts=0, next_attempt_at=now, url — из платежа); один
// commit в конце.
//
// Отсутствующая запись — domain.ErrPaymentNotFound; статус != PENDING
// (завершён конкурентным дублем) — domain.ErrAlreadyCompleted. В обоих
// случаях запись не изменяется и commit не выполняется (откат).
func (r *paymentRepo) CompleteIfPending(ctx context.Context, id uuid.UUID, status domain.PaymentStatus) (*domain.Payment, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("complete payment: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op после Commit

	row := tx.QueryRow(ctx, `
		SELECT `+paymentColumns+`
		FROM payments
		WHERE id = $1
		FOR UPDATE`, id)

	p, err := scanPayment(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrPaymentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("complete payment: scan: %w", err)
	}
	if p.Status != domain.PaymentStatusPending {
		return nil, domain.ErrAlreadyCompleted
	}

	now := time.Now().UTC()

	if _, err := tx.Exec(ctx, `
		UPDATE payments
		SET status = $2, processed_at = $3, updated_at = $3
		WHERE id = $1`, id, status, now); err != nil {
		return nil, fmt.Errorf("complete payment: update: %w", err)
	}

	payload, err := webhookPayloadJSON(id, status, now)
	if err != nil {
		return nil, fmt.Errorf("complete payment: marshal webhook payload: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO webhook_deliveries (payment_id, url, payload, status, attempts, next_attempt_at)
		VALUES ($1, $2, $3, 'PENDING', 0, $4)`, id, p.WebhookURL, payload, now); err != nil {
		return nil, fmt.Errorf("complete payment: insert delivery: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("complete payment: commit: %w", err)
	}

	p.Status = status
	p.UpdatedAt = now
	p.ProcessedAt = &now
	return p, nil
}

// pyISOFormat — метка времени в форме Python datetime.isoformat():
// UTC, без суффикса зоны; дробная часть — ровно 6 знаков микросекунд
// при µs != 0 ("2026-11-26T15:19:39.817240"), отсутствует при µs == 0
// ("2026-11-26T15:19:39").
func pyISOFormat(t time.Time) string {
	u := t.UTC()
	s := u.Format("2006-01-02T15:04:05")
	if us := u.Nanosecond() / 1000; us != 0 {
		s += fmt.Sprintf(".%06d", us)
	}
	return s
}

// webhookPayloadJSON собирает JSON payload вебхука:
// {"payment_id": "<uuid>", "status": "<lowercase>", "updated_at":
// "<ISO-8601 UTC, +00:00>"}. Ключи отсортированы (encoding/json для map).
func webhookPayloadJSON(id uuid.UUID, status domain.PaymentStatus, updatedAt time.Time) ([]byte, error) {
	return json.Marshal(map[string]string{
		"payment_id": id.String(),
		"status":     strings.ToLower(string(status)),
		"updated_at": pyISOFormat(updatedAt) + "+00:00",
	})
}
