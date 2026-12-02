package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"payment-processing/internal/config"
	"payment-processing/internal/domain"
)

// requireIntegration — пропуск теста, если флаг RUN_INTEGRATION_TESTS не
// задан: гейт обязан проходить без PostgreSQL и RabbitMQ.
func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("RUN_INTEGRATION_TESTS") != "1" {
		t.Skip("интеграционный тест: задайте RUN_INTEGRATION_TESTS=1 для запуска")
	}
}

// testDatabaseURL — DSN из TEST_DATABASE_URL; дефолт — postgres из
// docker-compose (user/password/payments@postgres:5432).
func testDatabaseURL() string {
	if dsn := os.Getenv("TEST_DATABASE_URL"); dsn != "" {
		return dsn
	}
	return "postgres://user:password@postgres:5432/payments"
}

// migrateTestDB применяет встроенные миграции (идемпотентно).
func migrateTestDB(t *testing.T, dsn string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("разбор DSN %q: %v", dsn, err)
	}
	if u.User == nil {
		t.Fatalf("DSN %q: не указан пользователь", dsn)
	}
	pass, _ := u.User.Password()
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("разбор порта DSN %q: %v", dsn, err)
	}
	cfg := &config.Config{
		PostgresUser:     u.User.Username(),
		PostgresPassword: pass,
		PostgresHost:     u.Hostname(),
		PostgresPort:     port,
		PostgresDB:       strings.TrimPrefix(u.Path, "/"),
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := Migrate(ctx, cfg); err != nil {
		t.Fatalf("применение миграций: %v", err)
	}
}

// newTestPool — пул к тестовой БД со схемой.
func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := testDatabaseURL()
	migrateTestDB(t, dsn)
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("создание пула: %v", err)
	}
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("проверка доступности БД: %v", err)
	}
	return pool
}

// sameJSON — семантическое равенство JSON (JSONB переставляет ключи и
// форматирует пробелы).
func sameJSON(t *testing.T, a, b []byte) bool {
	t.Helper()
	var ma, mb any
	if err := json.Unmarshal(a, &ma); err != nil {
		t.Fatalf("unmarshal %q: %v", a, err)
		return false
	}
	if err := json.Unmarshal(b, &mb); err != nil {
		t.Fatalf("unmarshal %q: %v", b, err)
		return false
	}
	return reflect.DeepEqual(ma, mb)
}

// newTestPayment — платёж со всеми опциональными полями.
func newTestPayment(key string) *domain.Payment {
	desc := "тестовый платёж"
	hash := "hash-" + uuid.NewString()
	return &domain.Payment{
		ID:             uuid.New(),
		Amount:         "1500.50",
		Currency:       domain.CurrencyRUB,
		Status:         domain.PaymentStatusPending,
		Description:    &desc,
		Metadata:       json.RawMessage(`{"sku":"A-100","qty":2}`),
		IdempotencyKey: key,
		RequestHash:    &hash,
		WebhookURL:     "http://receiver.local/webhook",
	}
}

func newOutboxFor(p *domain.Payment) *domain.Outbox {
	return &domain.Outbox{
		ID:      uuid.New(),
		Topic:   "payments.new",
		Payload: json.RawMessage(fmt.Sprintf(`{"payment_id":"%s","attempts":0}`, p.ID)),
	}
}

func countWhere(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("подсчёт строк: %v", err)
	}
	return n
}

// checkPayment — сравнение прочитанного платежа с ожидаемым; метки
// времени заполняет БД, поэтому проверяем только их непустоту.
func checkPayment(t *testing.T, got, want *domain.Payment) {
	t.Helper()
	if got.ID != want.ID {
		t.Errorf("ID = %s, ожидаю %s", got.ID, want.ID)
	}
	if got.Amount != want.Amount {
		t.Errorf("Amount = %q, ожидаю %q", got.Amount, want.Amount)
	}
	if got.Currency != want.Currency {
		t.Errorf("Currency = %q, ожидаю %q", got.Currency, want.Currency)
	}
	if got.Status != want.Status {
		t.Errorf("Status = %q, ожидаю %q", got.Status, want.Status)
	}
	if want.Description == nil {
		if got.Description != nil {
			t.Errorf("Description = %q, ожидаю nil", *got.Description)
		}
	} else if got.Description == nil || *got.Description != *want.Description {
		t.Errorf("Description = %v, ожидаю %q", got.Description, *want.Description)
	}
	if !sameJSON(t, got.Metadata, want.Metadata) {
		t.Errorf("Metadata = %s, ожидаю %s", got.Metadata, want.Metadata)
	}
	if got.IdempotencyKey != want.IdempotencyKey {
		t.Errorf("IdempotencyKey = %q, ожидаю %q", got.IdempotencyKey, want.IdempotencyKey)
	}
	if want.RequestHash == nil {
		if got.RequestHash != nil {
			t.Errorf("RequestHash = %q, ожидаю nil", *got.RequestHash)
		}
	} else if got.RequestHash == nil || *got.RequestHash != *want.RequestHash {
		t.Errorf("RequestHash = %v, ожидаю %q", got.RequestHash, *want.RequestHash)
	}
	if got.WebhookURL != want.WebhookURL {
		t.Errorf("WebhookURL = %q, ожидаю %q", got.WebhookURL, want.WebhookURL)
	}
	if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
		t.Errorf("БД не заполнила метки времени: created_at=%v updated_at=%v", got.CreatedAt, got.UpdatedAt)
	}
	if got.ProcessedAt != nil {
		t.Errorf("ProcessedAt = %v, ожидаю nil", *got.ProcessedAt)
	}
}

func TestCreateWithOutbox(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewPaymentRepository(pool)

	t.Run("создаются и платёж, и строка outbox", func(t *testing.T) {
		p := newTestPayment("it-create-" + uuid.NewString())
		o := newOutboxFor(p)
		if err := repo.CreateWithOutbox(ctx, p, o); err != nil {
			t.Fatalf("CreateWithOutbox: %v", err)
		}
		if p.CreatedAt.IsZero() || p.UpdatedAt.IsZero() {
			t.Fatalf("БД не заполнила метки времени: created_at=%v updated_at=%v", p.CreatedAt, p.UpdatedAt)
		}

		got, err := repo.GetByID(ctx, p.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		checkPayment(t, got, p)

		var topic string
		var payload []byte
		if err := pool.QueryRow(ctx, `SELECT topic, payload FROM outbox WHERE id = $1`, o.ID).
			Scan(&topic, &payload); err != nil {
			t.Fatalf("строки outbox с id %s нет: %v", o.ID, err)
		}
		if topic != o.Topic {
			t.Errorf("outbox.topic = %q, ожидаю %q", topic, o.Topic)
		}
		if !sameJSON(t, payload, o.Payload) {
			t.Errorf("outbox.payload = %s, ожидаю %s", payload, o.Payload)
		}
	})

	t.Run("конфликт ключа: ErrIdempotencyKeyTaken и новых строк нет", func(t *testing.T) {
		first := newTestPayment("it-conflict-" + uuid.NewString())
		if err := repo.CreateWithOutbox(ctx, first, newOutboxFor(first)); err != nil {
			t.Fatalf("первый CreateWithOutbox: %v", err)
		}

		second := newTestPayment(first.IdempotencyKey) // тот же ключ, другой ID
		second.Amount = "2500.00"
		secondOut := newOutboxFor(second)
		err := repo.CreateWithOutbox(ctx, second, secondOut)
		if !errors.Is(err, domain.ErrIdempotencyKeyTaken) {
			t.Fatalf("ожидаю ErrIdempotencyKeyTaken, получила %v", err)
		}
		if _, err := repo.GetByID(ctx, second.ID); !errors.Is(err, domain.ErrPaymentNotFound) {
			t.Fatalf("второй платёж не должен существовать, получила %v", err)
		}
		if n := countWhere(t, pool, `SELECT count(*) FROM payments WHERE idempotency_key = $1`, first.IdempotencyKey); n != 1 {
			t.Fatalf("строк с ключом %s: %d, ожидаю 1", first.IdempotencyKey, n)
		}
		// откат затронул и INSERT в outbox
		var one int
		if err := pool.QueryRow(ctx, `SELECT 1 FROM outbox WHERE id = $1`, secondOut.ID).Scan(&one); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("вторая строка outbox должна быть откатана, получила %v", err)
		}
	})
}

func TestGetByID(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewPaymentRepository(pool)

	t.Run("найдено", func(t *testing.T) {
		p := newTestPayment("it-getbyid-" + uuid.NewString())
		if err := repo.CreateWithOutbox(ctx, p, newOutboxFor(p)); err != nil {
			t.Fatalf("CreateWithOutbox: %v", err)
		}
		got, err := repo.GetByID(ctx, p.ID)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		checkPayment(t, got, p)
	})

	t.Run("не найдено", func(t *testing.T) {
		if _, err := repo.GetByID(ctx, uuid.New()); !errors.Is(err, domain.ErrPaymentNotFound) {
			t.Fatalf("ожидаю ErrPaymentNotFound, получила %v", err)
		}
	})
}

func TestGetByIdempotencyKey(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewPaymentRepository(pool)

	t.Run("найдено", func(t *testing.T) {
		p := newTestPayment("it-getbykey-" + uuid.NewString())
		if err := repo.CreateWithOutbox(ctx, p, newOutboxFor(p)); err != nil {
			t.Fatalf("CreateWithOutbox: %v", err)
		}
		got, err := repo.GetByIdempotencyKey(ctx, p.IdempotencyKey)
		if err != nil {
			t.Fatalf("GetByIdempotencyKey: %v", err)
		}
		checkPayment(t, got, p)
	})

	t.Run("не найдено", func(t *testing.T) {
		if _, err := repo.GetByIdempotencyKey(ctx, "it-not-exist-"+uuid.NewString()); !errors.Is(err, domain.ErrPaymentNotFound) {
			t.Fatalf("ожидаю ErrPaymentNotFound, получила %v", err)
		}
	})
}

func TestCompleteIfPending(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewPaymentRepository(pool)

	t.Run("успех: статус, метки времени и PENDING-доставка", func(t *testing.T) {
		p := newTestPayment("it-complete-" + uuid.NewString())
		if err := repo.CreateWithOutbox(ctx, p, newOutboxFor(p)); err != nil {
			t.Fatalf("CreateWithOutbox: %v", err)
		}
		before := time.Now().UTC()
		done, err := repo.CompleteIfPending(ctx, p.ID, domain.PaymentStatusSucceeded)
		if err != nil {
			t.Fatalf("CompleteIfPending: %v", err)
		}
		if done.Status != domain.PaymentStatusSucceeded {
			t.Errorf("Status = %q, ожидаю SUCCEEDED", done.Status)
		}
		if done.ProcessedAt == nil {
			t.Fatal("ProcessedAt = nil, ожидаю значение")
		}
		if !done.UpdatedAt.Equal(*done.ProcessedAt) {
			t.Errorf("UpdatedAt = %v, ProcessedAt = %v, обязаны совпадать", done.UpdatedAt, *done.ProcessedAt)
		}
		if done.UpdatedAt.Before(before) || done.UpdatedAt.After(time.Now().UTC()) {
			t.Errorf("ProcessedAt %v вне окна вызова", *done.ProcessedAt)
		}

		var (
			status      string
			urlStr      string
			attempts    int
			payload     []byte
			nextAttempt time.Time
			processedAt time.Time
			updatedAt   time.Time
		)
		err = pool.QueryRow(ctx, `
			SELECT d.status, d.url, d.attempts, d.payload, d.next_attempt_at, p.processed_at, p.updated_at
			FROM webhook_deliveries d
			JOIN payments p ON p.id = d.payment_id
			WHERE d.payment_id = $1`, p.ID).
			Scan(&status, &urlStr, &attempts, &payload, &nextAttempt, &processedAt, &updatedAt)
		if err != nil {
			t.Fatalf("строки доставки нет: %v", err)
		}
		if n := countWhere(t, pool, `SELECT count(*) FROM webhook_deliveries WHERE payment_id = $1`, p.ID); n != 1 {
			t.Fatalf("строк доставки: %d, ожидаю 1", n)
		}
		if status != "PENDING" {
			t.Errorf("delivery.status = %q, ожидаю PENDING", status)
		}
		if attempts != 0 {
			t.Errorf("delivery.attempts = %d, ожидаю 0", attempts)
		}
		if urlStr != p.WebhookURL {
			t.Errorf("delivery.url = %q, ожидаю %q", urlStr, p.WebhookURL)
		}
		// в БД: next_attempt_at = processed_at = updated_at (один now)
		if !nextAttempt.Equal(processedAt) || !processedAt.Equal(updatedAt) {
			t.Errorf("next_attempt_at=%v processed_at=%v updated_at=%v обязаны совпасть", nextAttempt, processedAt, updatedAt)
		}
		// payload: payment_id, lowercase-статус, updated_at в форме
		// Python datetime.isoformat() (UTC, суффикс +00:00)
		var fields map[string]string
		if err := json.Unmarshal(payload, &fields); err != nil {
			t.Fatalf("payload не JSON-объект: %v", err)
		}
		if len(fields) != 3 {
			t.Errorf("полей в payload: %d, ожидаю 3: %s", len(fields), payload)
		}
		if fields["payment_id"] != p.ID.String() {
			t.Errorf("payload.payment_id = %q, ожидаю %q", fields["payment_id"], p.ID)
		}
		if fields["status"] != "succeeded" {
			t.Errorf("payload.status = %q, ожидаю lowercase succeeded", fields["status"])
		}
		if !strings.HasSuffix(fields["updated_at"], "+00:00") {
			t.Errorf("payload.updated_at %q без суффикса +00:00", fields["updated_at"])
		}
		ts, err := time.Parse("2006-01-02T15:04:05.999999-07:00", fields["updated_at"])
		if err != nil {
			t.Fatalf("payload.updated_at %q не ISO-8601: %v", fields["updated_at"], err)
		}
		if !ts.Equal(processedAt.UTC()) {
			t.Errorf("payload.updated_at = %v, ожидаю %v (точность до микросекунд)", ts, processedAt)
		}
		if wantTS := pyISOFormat(processedAt) + "+00:00"; fields["updated_at"] != wantTS {
			t.Errorf("payload.updated_at = %q, ожидаю точный формат %q", fields["updated_at"], wantTS)
		}
	})

	t.Run("неизвестный id: ErrPaymentNotFound", func(t *testing.T) {
		_, err := repo.CompleteIfPending(ctx, uuid.New(), domain.PaymentStatusSucceeded)
		if !errors.Is(err, domain.ErrPaymentNotFound) {
			t.Fatalf("ожидаю ErrPaymentNotFound, получила %v", err)
		}
	})

	t.Run("не-PENDING: ErrAlreadyCompleted и запись не изменена", func(t *testing.T) {
		p := newTestPayment("it-already-" + uuid.NewString())
		if err := repo.CreateWithOutbox(ctx, p, newOutboxFor(p)); err != nil {
			t.Fatalf("CreateWithOutbox: %v", err)
		}
		if _, err := repo.CompleteIfPending(ctx, p.ID, domain.PaymentStatusSucceeded); err != nil {
			t.Fatalf("первый CompleteIfPending: %v", err)
		}

		var processedBefore time.Time
		if err := pool.QueryRow(ctx, `SELECT processed_at FROM payments WHERE id = $1`, p.ID).
			Scan(&processedBefore); err != nil {
			t.Fatalf("чтение processed_at: %v", err)
		}

		second, err := repo.CompleteIfPending(ctx, p.ID, domain.PaymentStatusFailed)
		if !errors.Is(err, domain.ErrAlreadyCompleted) {
			t.Fatalf("ожидаю ErrAlreadyCompleted, получила %v", err)
		}
		if second != nil {
			t.Errorf("возвращён платёж %+v, ожидаю nil", second)
		}

		var status string
		var processedAfter *time.Time
		if err := pool.QueryRow(ctx, `SELECT status, processed_at FROM payments WHERE id = $1`, p.ID).
			Scan(&status, &processedAfter); err != nil {
			t.Fatalf("чтение платежа: %v", err)
		}
		if status != "SUCCEEDED" {
			t.Errorf("status = %q, ожидаю SUCCEEDED (без изменений)", status)
		}
		if processedAfter == nil || !processedAfter.Equal(processedBefore) {
			t.Errorf("processed_at изменился: %v -> %v", processedBefore, processedAfter)
		}
		if n := countWhere(t, pool, `SELECT count(*) FROM webhook_deliveries WHERE payment_id = $1`, p.ID); n != 1 {
			t.Errorf("строк доставки: %d, ожидаю 1 (новая строка не создаётся)", n)
		}
	})
}

func TestPyISOFormat(t *testing.T) {
	cases := []struct {
		name string
		in   time.Time
		want string
	}{
		{"6 знаков микросекунд", time.Date(2026, 11, 26, 15, 19, 39, 817240000, time.UTC), "2026-11-26T15:19:39.817240"},
		{"нули в начале дробной части", time.Date(2026, 11, 26, 15, 19, 39, 500000, time.UTC), "2026-11-26T15:19:39.000500"},
		{"без дробной части при µs == 0", time.Date(2026, 11, 26, 15, 19, 39, 0, time.UTC), "2026-11-26T15:19:39"},
		{"не-UTC зона приводится к UTC", time.Date(2026, 11, 26, 17, 19, 39, 817240000, time.FixedZone("UTC+2", 7200)), "2026-11-26T15:19:39.817240"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pyISOFormat(tc.in); got != tc.want {
				t.Errorf("pyISOFormat(%v) = %q, ожидаю %q", tc.in, got, tc.want)
			}
		})
	}
}
