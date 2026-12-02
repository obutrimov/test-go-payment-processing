package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"payment-processing/internal/config"
	"payment-processing/internal/domain"
)

// testWebhookConfig — политика ретраев по умолчанию docker-compose
// (5 попыток, initial 2с, max 60с), HTTP-таймаут 10с и параметры
// диспетчера 100/4 (аренда на весь батч — 25 * (10с + 5с) + 5с = 380с).
func testWebhookConfig() *config.Config {
	return &config.Config{
		WebhookMaxAttempts:         5,
		WebhookBackoffInitial:      2 * time.Second,
		WebhookBackoffMax:          60 * time.Second,
		WebhookHTTPTimeout:         10 * time.Second,
		WebhookDispatchBatchSize:   100,
		WebhookDispatchConcurrency: 4,
	}
}

// testLease — аренда на весь батч, как в конструкторе: волны по
// concurrency параллельных доставок (каждая HTTP_TIMEOUT + 5с на запись
// исхода) плюс 5с запас.
func testLease(cfg *config.Config) time.Duration {
	concurrency := cfg.WebhookDispatchConcurrency
	if concurrency < 1 {
		concurrency = 1
	}
	waves := (cfg.WebhookDispatchBatchSize + concurrency - 1) / concurrency
	if waves < 1 {
		waves = 1
	}
	return time.Duration(waves)*(cfg.WebhookHTTPTimeout+5*time.Second) + 5*time.Second
}

// insertTestPayment — платёж для FK webhook_deliveries.payment_id (14.3).
func insertTestPayment(t *testing.T, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO payments (id, amount, currency, status, idempotency_key, webhook_url)
		 VALUES ($1, '100.00', 'RUB', 'PENDING', $2, $3)`,
		id, "it-wh-"+id.String(), "http://receiver.local/webhook")
	if err != nil {
		t.Fatalf("вставка платежа: %v", err)
	}
	return id
}

// insertDelivery — доставка с явными next_attempt_at и created_at:
// ORDER BY created_at в FetchDue остаётся детерминированным. Микросекунды —
// разрешение timestamptz, поэтому значения обрезаются до микросекунд.
func insertDelivery(t *testing.T, pool *pgxpool.Pool, paymentID uuid.UUID, status string, attempts int, nextAttemptAt, createdAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := pool.Exec(context.Background(), `
		INSERT INTO webhook_deliveries (id, payment_id, url, payload, status, attempts, next_attempt_at, created_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8)`,
		id, paymentID, "http://receiver.local/webhook",
		`{"payment_id":"`+paymentID.String()+`"}`, status, attempts, nextAttemptAt, createdAt)
	if err != nil {
		t.Fatalf("вставка доставки: %v", err)
	}
	return id
}

type deliveryState struct {
	status        string
	attempts      int
	nextAttemptAt time.Time
	sentAt        *time.Time
}

func scanDelivery(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) deliveryState {
	t.Helper()
	var s deliveryState
	err := pool.QueryRow(context.Background(),
		`SELECT status, attempts, next_attempt_at, sent_at FROM webhook_deliveries WHERE id = $1`, id).
		Scan(&s.status, &s.attempts, &s.nextAttemptAt, &s.sentAt)
	if err != nil {
		t.Fatalf("чтение доставки %s: %v", id, err)
	}
	return s
}

func TestFetchDue(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	cfg := testWebhookConfig()
	repo := NewWebhookDeliveryRepository(pool, cfg)
	// Аренда на весь батч: waves * (HTTP_TIMEOUT + 5с) + 5с.
	lease := testLease(cfg)

	if _, err := pool.Exec(ctx, `DELETE FROM webhook_deliveries`); err != nil {
		t.Fatalf("очистка webhook_deliveries: %v", err)
	}

	paymentID := insertTestPayment(t, pool)
	now := time.Now().UTC().Truncate(time.Microsecond)
	base := now.Add(-2 * time.Hour)
	dueOld := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(-time.Hour), base)
	notDue := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(time.Hour), base.Add(time.Second))
	sent := insertDelivery(t, pool, paymentID, "SENT", 1, now.Add(-time.Hour), base.Add(2*time.Second))
	failed := insertDelivery(t, pool, paymentID, "FAILED", 5, now.Add(-time.Hour), base.Add(3*time.Second))

	t.Run("только PENDING с просроченным next_attempt_at", func(t *testing.T) {
		fetchAt := time.Now().UTC()
		due, err := repo.FetchDue(ctx, 100)
		if err != nil {
			t.Fatalf("FetchDue: %v", err)
		}
		if len(due) != 1 {
			t.Fatalf("доставок = %d, ожидаю 1: %+v", len(due), due)
		}
		d := due[0]
		if d.ID != dueOld {
			t.Errorf("ID = %s, ожидаю %s", d.ID, dueOld)
		}
		if d.PaymentID != paymentID {
			t.Errorf("PaymentID = %s, ожидаю %s", d.PaymentID, paymentID)
		}
		if d.Status != domain.DeliveryStatusPending {
			t.Errorf("Status = %q, ожидаю PENDING", d.Status)
		}
		if d.Attempts != 0 {
			t.Errorf("Attempts = %d, ожидаю 0", d.Attempts)
		}
		if d.URL != "http://receiver.local/webhook" {
			t.Errorf("URL = %q", d.URL)
		}
		if !sameJSON(t, d.Payload, []byte(`{"payment_id":"`+paymentID.String()+`"}`)) {
			t.Errorf("Payload = %s", d.Payload)
		}
		// FetchDue продлил аренду: next_attempt_at сдвинут на
		// fetchAt + lease, а не остался на сроке давности.
		if !d.NextAttemptAt.After(fetchAt) || !d.NextAttemptAt.Before(fetchAt.Add(lease+time.Second)) {
			t.Errorf("NextAttemptAt = %v, ожидаю продлённую аренду в (%v, %v)", d.NextAttemptAt, fetchAt, fetchAt.Add(lease))
		}
		if !d.CreatedAt.Equal(base) {
			t.Errorf("CreatedAt = %v, ожидаю %v", d.CreatedAt, base)
		}
		if d.SentAt != nil {
			t.Errorf("SentAt = %v, ожидаю nil", *d.SentAt)
		}
		for _, skip := range []uuid.UUID{notDue, sent, failed} {
			if skip == d.ID {
				t.Errorf("запись %s не должна была попасть в батч", skip)
			}
		}
	})

	t.Run("limit: сначала самые старые", func(t *testing.T) {
		// dueOld занята арендой первого FetchDue — имитируем её истечение.
		resetLease := func(id uuid.UUID) {
			t.Helper()
			if _, err := pool.Exec(ctx, `UPDATE webhook_deliveries SET next_attempt_at = NOW() - interval '1 hour' WHERE id = $1`, id); err != nil {
				t.Fatalf("сброс аренды %s: %v", id, err)
			}
		}
		resetLease(dueOld)
		dueNewer := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(-30*time.Minute), now.Add(-30*time.Minute))

		batch, err := repo.FetchDue(ctx, 1)
		if err != nil {
			t.Fatalf("FetchDue: %v", err)
		}
		if len(batch) != 1 {
			t.Fatalf("размер батча = %d, ожидаю 1", len(batch))
		}
		if batch[0].ID != dueOld {
			t.Errorf("ID = %s, ожидаю %s (самая старая по created_at)", batch[0].ID, dueOld)
		}

		// Снова имитируем истечение аренды dueOld: оба просроченных
		// PENDING возвращаются в порядке created_at.
		resetLease(dueOld)
		rest, err := repo.FetchDue(ctx, 100)
		if err != nil {
			t.Fatalf("FetchDue: %v", err)
		}
		if len(rest) != 2 || rest[0].ID != dueOld || rest[1].ID != dueNewer {
			t.Fatalf("второй батч = %+v, ожидаю [%s, %s]", rest, dueOld, dueNewer)
		}
	})

	t.Run("нечего доставлять: пустой срез без ошибки", func(t *testing.T) {
		if _, err := pool.Exec(ctx, `DELETE FROM webhook_deliveries`); err != nil {
			t.Fatalf("очистка: %v", err)
		}
		due, err := repo.FetchDue(ctx, 100)
		if err != nil {
			t.Fatalf("FetchDue: %v", err)
		}
		if len(due) != 0 {
			t.Errorf("доставок = %d, ожидаю 0", len(due))
		}
	})
}

// TestFetchDueLease — claim-аренда: два последовательных FetchDue
// (имитация двух реплик) не пересекаются, пока действует аренда; после
// её истечения доставка снова доступна для выборки.
func TestFetchDueLease(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	cfg := testWebhookConfig()
	repo := NewWebhookDeliveryRepository(pool, cfg)
	lease := testLease(cfg)

	if _, err := pool.Exec(ctx, `DELETE FROM webhook_deliveries`); err != nil {
		t.Fatalf("очистка webhook_deliveries: %v", err)
	}
	paymentID := insertTestPayment(t, pool)
	now := time.Now().UTC().Truncate(time.Microsecond)
	id := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(-time.Hour), now)

	t.Run("два последовательных FetchDue не пересекаются при действующей аренде", func(t *testing.T) {
		first, err := repo.FetchDue(ctx, 10)
		if err != nil {
			t.Fatalf("первый FetchDue: %v", err)
		}
		if len(first) != 1 || first[0].ID != id {
			t.Fatalf("первый батч = %+v, ожидаю одну доставку %s", first, id)
		}

		// «Вторая реплика»: строка занята арендой — выбрать её нельзя.
		second, err := repo.FetchDue(ctx, 10)
		if err != nil {
			t.Fatalf("второй FetchDue: %v", err)
		}
		if len(second) != 0 {
			t.Fatalf("второй FetchDue = %d строк, ожидаю 0 (аренда действует)", len(second))
		}

		// В БД аренда продлена: next_attempt_at в будущем.
		s := scanDelivery(t, pool, id)
		if !s.nextAttemptAt.After(now) || !s.nextAttemptAt.Before(now.Add(lease+time.Second)) {
			t.Errorf("next_attempt_at = %v, ожидаю продлённую аренду в (%v, %v)", s.nextAttemptAt, now, now.Add(lease))
		}
	})

	t.Run("после истечения аренды доставка выбирается снова", func(t *testing.T) {
		// Имитация истечения аренды: срок давности снова наступил.
		if _, err := pool.Exec(ctx, `UPDATE webhook_deliveries SET next_attempt_at = NOW() - interval '1 hour' WHERE id = $1`, id); err != nil {
			t.Fatalf("сброс аренды: %v", err)
		}
		again, err := repo.FetchDue(ctx, 10)
		if err != nil {
			t.Fatalf("FetchDue после истечения аренды: %v", err)
		}
		if len(again) != 1 || again[0].ID != id {
			t.Fatalf("батч = %+v, ожидаю одну доставку %s", again, id)
		}
	})
}

func TestMarkSent(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewWebhookDeliveryRepository(pool, testWebhookConfig())

	if _, err := pool.Exec(ctx, `DELETE FROM webhook_deliveries`); err != nil {
		t.Fatalf("очистка webhook_deliveries: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	paymentID := insertTestPayment(t, pool)
	id := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(-time.Hour), now)

	before := time.Now().UTC()
	if err := repo.MarkSent(ctx, id); err != nil {
		t.Fatalf("MarkSent: %v", err)
	}
	s := scanDelivery(t, pool, id)
	if s.status != "SENT" {
		t.Errorf("status = %q, ожидаю SENT", s.status)
	}
	if s.sentAt == nil {
		t.Fatal("sent_at = NULL, ожидаю значение")
	}
	if s.sentAt.Before(before) || s.sentAt.After(time.Now().UTC()) {
		t.Errorf("sent_at %v вне окна вызова", *s.sentAt)
	}
	if s.attempts != 0 {
		t.Errorf("attempts = %d, должен остаться без изменений (0)", s.attempts)
	}

	// неизвестный id: no-op без ошибки
	if err := repo.MarkSent(ctx, uuid.New()); err != nil {
		t.Fatalf("MarkSent для неизвестного id: %v", err)
	}
}

// TestMarkSentSettledNoOp — после истечения аренды доставка, уже
// отправленная «первой репликой», повторно выбрана «второй»: MarkSent
// и RecordFailure на завершённой строке — no-op без ошибки, чужой SENT
// не перетирается (нет SENT→FAILED).
func TestMarkSentSettledNoOp(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewWebhookDeliveryRepository(pool, testWebhookConfig())

	if _, err := pool.Exec(ctx, `DELETE FROM webhook_deliveries`); err != nil {
		t.Fatalf("очистка webhook_deliveries: %v", err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	paymentID := insertTestPayment(t, pool)
	id := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(-time.Hour), now)

	// «Первая реплика»: выбрала доставку и отправила.
	due, err := repo.FetchDue(ctx, 10)
	if err != nil {
		t.Fatalf("FetchDue: %v", err)
	}
	if len(due) != 1 || due[0].ID != id {
		t.Fatalf("батч = %+v, ожидаю доставку %s", due, id)
	}
	if err := repo.MarkSent(ctx, id); err != nil {
		t.Fatalf("MarkSent: %v", err)
	}
	first := scanDelivery(t, pool, id)
	if first.status != "SENT" {
		t.Fatalf("status = %q, ожидаю SENT", first.status)
	}

	// «Вторая реплика» (аренда истекла, чужой MarkSent ещё не видела):
	// повторный MarkSent — no-op, sent_at не перетирается.
	if err := repo.MarkSent(ctx, id); err != nil {
		t.Fatalf("повторный MarkSent: %v (ожидаю no-op без ошибки)", err)
	}
	second := scanDelivery(t, pool, id)
	if second.status != "SENT" {
		t.Errorf("status = %q, ожидаю SENT", second.status)
	}
	if first.sentAt == nil || second.sentAt == nil || !second.sentAt.Equal(*first.sentAt) {
		t.Errorf("sent_at перетёрт: %v -> %v", first.sentAt, second.sentAt)
	}

	// RecordFailure на SENT-строке — no-op: нет перезаписи SENT→FAILED.
	if err := repo.RecordFailure(ctx, id); err != nil {
		t.Fatalf("RecordFailure на SENT: %v (ожидаю no-op без ошибки)", err)
	}
	third := scanDelivery(t, pool, id)
	if third.status != "SENT" {
		t.Errorf("status = %q, ожидаю SENT (нет перезаписи SENT->FAILED)", third.status)
	}
	if third.attempts != 0 {
		t.Errorf("attempts = %d, ожидаю 0 (без изменений)", third.attempts)
	}
}

func TestRecordFailure(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewWebhookDeliveryRepository(pool, testWebhookConfig())

	if _, err := pool.Exec(ctx, `DELETE FROM webhook_deliveries`); err != nil {
		t.Fatalf("очистка webhook_deliveries: %v", err)
	}

	t.Run("attempts+1 и рост backoff", func(t *testing.T) {
		paymentID := insertTestPayment(t, pool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		id := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(-time.Hour), now)

		// initial = 2с: повторы через 4с, 8с, 16с (2 * 2^attempts после инкремента)
		wantBackoff := []time.Duration{4 * time.Second, 8 * time.Second, 16 * time.Second}
		for i, want := range wantBackoff {
			before := time.Now().UTC()
			if err := repo.RecordFailure(ctx, id); err != nil {
				t.Fatalf("RecordFailure #%d: %v", i+1, err)
			}
			s := scanDelivery(t, pool, id)
			if s.status != "PENDING" {
				t.Errorf("после %d неудач status = %q, ожидаю PENDING", i+1, s.status)
			}
			if s.attempts != i+1 {
				t.Errorf("после %d неудач attempts = %d, ожидаю %d", i+1, s.attempts, i+1)
			}
			delta := s.nextAttemptAt.Sub(before)
			if delta < want-2*time.Second || delta > want+2*time.Second {
				t.Errorf("backoff после %d неудач = %v, ожидаю ≈ %v", i+1, delta, want)
			}
		}
	})

	t.Run("FAILED после 5, next_attempt_at на пятой не меняется", func(t *testing.T) {
		paymentID := insertTestPayment(t, pool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		id := insertDelivery(t, pool, paymentID, "PENDING", 0, now.Add(-time.Hour), now)

		var nextAfter4 time.Time
		for i := 1; i <= 5; i++ {
			if err := repo.RecordFailure(ctx, id); err != nil {
				t.Fatalf("RecordFailure #%d: %v", i, err)
			}
			if i == 4 {
				s := scanDelivery(t, pool, id)
				if s.status != "PENDING" {
					t.Fatalf("после 4 неудач status = %q, ожидаю PENDING", s.status)
				}
				nextAfter4 = s.nextAttemptAt
			}
		}
		s := scanDelivery(t, pool, id)
		if s.status != "FAILED" {
			t.Errorf("status = %q, ожидаю FAILED после 5 попыток", s.status)
		}
		if s.attempts != 5 {
			t.Errorf("attempts = %d, ожидаю 5", s.attempts)
		}
		if !s.nextAttemptAt.Equal(nextAfter4) {
			t.Errorf("next_attempt_at изменился на 5-й неудаче: %v -> %v", nextAfter4, s.nextAttemptAt)
		}
	})

	t.Run("неизвестный id: без ошибки", func(t *testing.T) {
		if err := repo.RecordFailure(ctx, uuid.New()); err != nil {
			t.Fatalf("RecordFailure для неизвестного id: %v", err)
		}
	})
}
