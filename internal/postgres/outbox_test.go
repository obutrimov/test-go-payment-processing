package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// insertOutboxRow — строка outbox с явным created_at: ORDER BY created_at
// в RelayBatch остаётся детерминированным.
func insertOutboxRow(t *testing.T, pool *pgxpool.Pool, topic, payload string, createdAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO outbox (id, payload, topic, created_at) VALUES ($1, $2::jsonb, $3, $4)`,
		id, payload, topic, createdAt)
	if err != nil {
		t.Fatalf("вставка в outbox: %v", err)
	}
	return id
}

type publishCall struct {
	topic   string
	payload []byte
}

func TestRelayBatch(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewOutboxRepository(pool)

	clean := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, `DELETE FROM outbox`); err != nil {
			t.Fatalf("очистка outbox: %v", err)
		}
	}

	t.Run("пустой outbox: (0, nil), publish не вызывается", func(t *testing.T) {
		clean()
		calls := 0
		n, err := repo.RelayBatch(ctx, 100, func(context.Context, string, []byte) error {
			calls++
			return nil
		})
		if err != nil {
			t.Fatalf("RelayBatch: %v", err)
		}
		if n != 0 {
			t.Errorf("удалено = %d, ожидаю 0", n)
		}
		if calls != 0 {
			t.Errorf("вызовов publish = %d, ожидаю 0", calls)
		}
	})

	t.Run("публикует и удаляет всё, в порядке created_at", func(t *testing.T) {
		clean()
		base := time.Now().UTC().Add(-time.Hour)
		want := []struct {
			topic   string
			payload string
		}{
			{"payments.new", `{"payment_id":"a"}`},
			{"payments.new", `{"payment_id":"b"}`},
			{"payments.new", `{"payment_id":"c"}`},
		}
		for i, w := range want {
			insertOutboxRow(t, pool, w.topic, w.payload, base.Add(time.Duration(i)*time.Second))
		}

		var calls []publishCall
		n, err := repo.RelayBatch(ctx, 100, func(_ context.Context, topic string, payload []byte) error {
			calls = append(calls, publishCall{topic: topic, payload: append([]byte(nil), payload...)})
			return nil
		})
		if err != nil {
			t.Fatalf("RelayBatch: %v", err)
		}
		if n != len(want) {
			t.Fatalf("удалено = %d, ожидаю %d", n, len(want))
		}
		if len(calls) != len(want) {
			t.Fatalf("вызовов publish = %d, ожидаю %d", len(calls), len(want))
		}
		for i, w := range want {
			if calls[i].topic != w.topic || !sameJSON(t, calls[i].payload, []byte(w.payload)) {
				t.Errorf("вызов %d = {%s %s}, ожидаю {%s %s}", i, calls[i].topic, calls[i].payload, w.topic, w.payload)
			}
		}
		if count := countWhere(t, pool, `SELECT count(*) FROM outbox`); count != 0 {
			t.Errorf("строк в outbox = %d, ожидаю 0", count)
		}
	})

	t.Run("уважает limit: берутся самые старые", func(t *testing.T) {
		clean()
		base := time.Now().UTC().Add(-time.Hour)
		insertOutboxRow(t, pool, "payments.new", `{"payment_id":"a"}`, base)
		insertOutboxRow(t, pool, "payments.new", `{"payment_id":"b"}`, base.Add(time.Second))
		newest := insertOutboxRow(t, pool, "payments.new", `{"payment_id":"c"}`, base.Add(2*time.Second))

		var payloads []string
		n, err := repo.RelayBatch(ctx, 2, func(_ context.Context, _ string, payload []byte) error {
			payloads = append(payloads, string(payload))
			return nil
		})
		if err != nil {
			t.Fatalf("RelayBatch: %v", err)
		}
		if n != 2 || len(payloads) != 2 {
			t.Fatalf("удалено = %d (вызовов %d), ожидаю 2", n, len(payloads))
		}
		if !sameJSON(t, []byte(payloads[0]), []byte(`{"payment_id":"a"}`)) ||
			!sameJSON(t, []byte(payloads[1]), []byte(`{"payment_id":"b"}`)) {
			t.Errorf("опубликовано = %v, ожидаю a затем b", payloads)
		}
		var id uuid.UUID
		if err := pool.QueryRow(ctx, `SELECT id FROM outbox`).Scan(&id); err != nil {
			t.Fatalf("в outbox должна остаться ровно одна строка: %v", err)
		}
		if id != newest {
			t.Errorf("осталась строка %s, ожидаю самую новую %s", id, newest)
		}
	})

	t.Run("ошибка publish: строка остаётся, батч продолжается", func(t *testing.T) {
		clean()
		base := time.Now().UTC().Add(-time.Hour)
		insertOutboxRow(t, pool, "payments.new", `{"payment_id":"a"}`, base)
		bad := insertOutboxRow(t, pool, "payments.new", `{"payment_id":"b"}`, base.Add(time.Second))
		insertOutboxRow(t, pool, "payments.new", `{"payment_id":"c"}`, base.Add(2*time.Second))

		called := 0
		n, err := repo.RelayBatch(ctx, 100, func(_ context.Context, _ string, payload []byte) error {
			called++
			if sameJSON(t, payload, []byte(`{"payment_id":"b"}`)) {
				return errors.New("broker unavailable")
			}
			return nil
		})
		// ошибка публикации не превращается в ошибку батча
		if err != nil {
			t.Fatalf("ошибка публикации не должна быть ошибкой батча: %v", err)
		}
		if n != 2 {
			t.Errorf("удалено = %d, ожидаю 2", n)
		}
		if called != 3 {
			t.Errorf("вызовов publish = %d, ожидаю 3 (батч продолжен после сбоя)", called)
		}
		var id uuid.UUID
		if err := pool.QueryRow(ctx, `SELECT id FROM outbox`).Scan(&id); err != nil {
			t.Fatalf("в outbox должна остаться ровно упавшая строка: %v", err)
		}
		if id != bad {
			t.Errorf("осталась строка %s, ожидаю %s", id, bad)
		}
	})
}
