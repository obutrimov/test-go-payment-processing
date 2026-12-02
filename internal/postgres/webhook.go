package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"payment-processing/internal/config"
	"payment-processing/internal/domain"
	"payment-processing/internal/repository"
)

type webhookRepo struct {
	pool *pgxpool.Pool
	// Политика ретраев из конфигурации (WEBHOOK_MAX_ATTEMPTS,
	// WEBHOOK_BACKOFF_INITIAL_SECONDS, WEBHOOK_BACKOFF_MAX_SECONDS):
	// не входит в сигнатуру интерфейса, поэтому передаётся конструктором.
	maxAttempts    int
	backoffInitial time.Duration
	backoffMax     time.Duration
	// lease — длительность аренды батча доставок при выборке FetchDue:
	// покрывает весь батч — волны по WEBHOOK_DISPATCH_CONCURRENCY
	// параллельных доставок (каждая до WEBHOOK_HTTP_TIMEOUT, +5с на запись
	// исхода после ответа) плюс 5с запас (по дефолтам 25 * 15с + 5с = 380с).
	lease time.Duration
}

// NewWebhookDeliveryRepository возвращает реализацию
// repository.WebhookDeliveryRepository; параметры ретраев и аренду
// доставок берёт из cfg. Аренда накрывает весь батч: батч
// WEBHOOK_DISPATCH_BATCH_SIZE доставок диспетчер доставляет волнами по
// WEBHOOK_DISPATCH_CONCURRENCY параллельных доставок, каждая занимает до
// WEBHOOK_HTTP_TIMEOUT (+5с на запись исхода), поэтому аренда —
// waves * (WEBHOOK_HTTP_TIMEOUT + 5с) + 5с, где
// waves = ceil(WEBHOOK_DISPATCH_BATCH_SIZE / WEBHOOK_DISPATCH_CONCURRENCY)
// (по дефолтам 380с); при короче аренде вторая реплика выбрала бы те же
// PENDING-строки, пока первая ещё доставляет.
func NewWebhookDeliveryRepository(pool *pgxpool.Pool, cfg *config.Config) repository.WebhookDeliveryRepository {
	concurrency := cfg.WebhookDispatchConcurrency
	if concurrency < 1 {
		concurrency = 1
	}
	waves := (cfg.WebhookDispatchBatchSize + concurrency - 1) / concurrency
	if waves < 1 {
		waves = 1
	}
	return &webhookRepo{
		pool:           pool,
		maxAttempts:    cfg.WebhookMaxAttempts,
		backoffInitial: cfg.WebhookBackoffInitial,
		backoffMax:     cfg.WebhookBackoffMax,
		lease:          time.Duration(waves)*(cfg.WebhookHTTPTimeout+5*time.Second) + 5*time.Second,
	}
}

// FetchDue выбирает батч доставок, срок которых наступил, и закрепляет их
// за этой репликой в одной транзакции: SELECT ... WHERE status='PENDING'
// AND next_attempt_at <= NOW() ORDER BY created_at LIMIT $1 FOR UPDATE
// SKIP LOCKED, затем продление аренды выбранных строк
// next_attempt_at = NOW() + lease (lease — аренда на весь батч, см.
// конструктор) и COMMIT. Аренда исключает пересечение выборок двух
// реплик, пока первая ещё доставляет: вторая реплика увидит продлённый
// next_attempt_at и не возьмёт те же строки; если доставка не успела за
// аренду (реплика упала), строка снова становится доступной — доставка
// повторится, at-least-once, а не lost.
// Маркировка исхода (MarkSent/RecordFailure) выполняется отдельными
// короткими транзакциями по PK. Нечего доставлять — пустой срез без
// ошибки.
func (r *webhookRepo) FetchDue(ctx context.Context, limit int) ([]domain.WebhookDelivery, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("fetch due: begin tx: %w", err)
	}

	rows, err := tx.Query(ctx, `
		SELECT id, payment_id, url, payload, status, attempts, next_attempt_at, created_at, sent_at
		FROM webhook_deliveries
		WHERE status = 'PENDING' AND next_attempt_at <= NOW()
		ORDER BY created_at
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		_ = tx.Rollback(ctx)
		return nil, fmt.Errorf("fetch due: query: %w", err)
	}

	var deliveries []domain.WebhookDelivery
	for rows.Next() {
		var d domain.WebhookDelivery
		var status string
		if err := rows.Scan(&d.ID, &d.PaymentID, &d.URL, &d.Payload, &status,
			&d.Attempts, &d.NextAttemptAt, &d.CreatedAt, &d.SentAt); err != nil {
			rows.Close()
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("fetch due: scan: %w", err)
		}
		d.Status = domain.DeliveryStatus(status)
		deliveries = append(deliveries, d)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		_ = tx.Rollback(ctx)
		return nil, fmt.Errorf("fetch due: rows: %w", err)
	}
	rows.Close()

	if len(deliveries) > 0 {
		ids := make([]uuid.UUID, len(deliveries))
		for i, d := range deliveries {
			ids[i] = d.ID
		}
		// Аренда продлевается в той же транзакции, что и выборка:
		// другие реплики не увидят строк, пока мы их не отдали.
		leaseRows, err := tx.Query(ctx, `
			UPDATE webhook_deliveries
			SET next_attempt_at = NOW() + make_interval(secs => $2)
			WHERE id = ANY($1)
			RETURNING id, next_attempt_at`, ids, r.lease.Seconds())
		if err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("fetch due: extend lease: %w", err)
		}
		// Возвращаемый срез отражает закоммиченное состояние:
		// next_attempt_at — уже продлённая аренда, а не срок давности.
		byID := make(map[uuid.UUID]*domain.WebhookDelivery, len(deliveries))
		for i := range deliveries {
			byID[deliveries[i].ID] = &deliveries[i]
		}
		for leaseRows.Next() {
			var id uuid.UUID
			var next time.Time
			if err := leaseRows.Scan(&id, &next); err != nil {
				leaseRows.Close()
				_ = tx.Rollback(ctx)
				return nil, fmt.Errorf("fetch due: lease scan: %w", err)
			}
			if d, ok := byID[id]; ok {
				d.NextAttemptAt = next
			}
		}
		if err := leaseRows.Err(); err != nil {
			leaseRows.Close()
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("fetch due: lease rows: %w", err)
		}
		leaseRows.Close()
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("fetch due: commit: %w", err)
	}
	return deliveries, nil
}

// MarkSent помечает доставку выполненной отдельной короткой транзакцией:
// UPDATE status='SENT', sent_at=NOW() WHERE id AND status='PENDING'.
// 0 обновлённых строк — не ошибка: после истечения аренды доставка могла
// быть отправлена другой репликой (или уже была SENT/FAILED) — чужой SENT
// не перетирается, лог на уровне debug.
func (r *webhookRepo) MarkSent(ctx context.Context, id uuid.UUID) error {
	res, err := r.pool.Exec(ctx, `
		UPDATE webhook_deliveries
		SET status = 'SENT', sent_at = NOW()
		WHERE id = $1 AND status = 'PENDING'`, id)
	if err != nil {
		return fmt.Errorf("mark sent: %w", err)
	}
	if res.RowsAffected() == 0 {
		slog.Debug("Webhook delivery already settled, skipping MarkSent", "delivery_id", id)
	}
	return nil
}

// RecordFailure фиксирует неудачную попытку доставки отдельной короткой
// транзакцией одним атомарным UPDATE (только для строк PENDING — чужой
// SENT/FAILED не перетирается): attempts += 1; если attempts достигли
// максимума — status='FAILED' (терминально, ретраев больше не будет),
// иначе next_attempt_at = NOW() +
// min(backoff_initial * 2^attempts, backoff_max) сек, где attempts —
// значение после инкремента (при дефолтах: 4с, 8с, 16с, 32с).
// Отсутствующая запись или уже завершённая доставка — no-op без ошибки
// (UPDATE не затрагивает строк).
func (r *webhookRepo) RecordFailure(ctx context.Context, id uuid.UUID) error {
	if _, err := r.pool.Exec(ctx, `
		UPDATE webhook_deliveries
		SET attempts = attempts + 1,
		    status = CASE WHEN attempts + 1 >= $2 THEN 'FAILED' ELSE status END,
		    next_attempt_at = CASE
		        WHEN attempts + 1 >= $2 THEN next_attempt_at
		        ELSE NOW() + make_interval(secs => LEAST($3 * power(2, attempts + 1), $4))
		    END
		WHERE id = $1 AND status = 'PENDING'`,
		id, r.maxAttempts, r.backoffInitial.Seconds(), r.backoffMax.Seconds()); err != nil {
		return fmt.Errorf("record failure: %w", err)
	}
	return nil
}
