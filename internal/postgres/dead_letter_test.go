package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestDeadLetterSave(t *testing.T) {
	requireIntegration(t)
	pool := newTestPool(t)
	ctx := context.Background()
	repo := NewDeadLetterRepository(pool)

	if _, err := pool.Exec(ctx, `DELETE FROM dead_letters`); err != nil {
		t.Fatalf("очистка dead_letters: %v", err)
	}

	t.Run("текст ошибки сохраняется", func(t *testing.T) {
		payload := `{"payment_id":"` + uuid.NewString() + `","attempts":3}`
		const queue = "payments.new.dlq"
		const errMsg = "Payment processing failed: retries exhausted"

		if err := repo.Save(ctx, queue, []byte(payload), errMsg); err != nil {
			t.Fatalf("Save: %v", err)
		}

		var (
			gotQueue   string
			gotPayload []byte
			gotErr     *string
			createdAt  time.Time
		)
		err := pool.QueryRow(ctx,
			`SELECT queue, payload, "error", created_at FROM dead_letters WHERE queue = $1 AND payload = $2::jsonb`,
			queue, payload).Scan(&gotQueue, &gotPayload, &gotErr, &createdAt)
		if err != nil {
			t.Fatalf("строки dead_letters нет: %v", err)
		}
		if gotQueue != queue {
			t.Errorf("queue = %q, ожидаю %q", gotQueue, queue)
		}
		if !sameJSON(t, gotPayload, []byte(payload)) {
			t.Errorf("payload = %s, ожидаю %s", gotPayload, payload)
		}
		if gotErr == nil || *gotErr != errMsg {
			t.Errorf("error = %v, ожидаю %q", gotErr, errMsg)
		}
		if createdAt.IsZero() {
			t.Error("created_at не заполнен")
		}
		if n := countWhere(t, pool, `SELECT count(*) FROM dead_letters WHERE queue = $1 AND payload = $2::jsonb`, queue, payload); n != 1 {
			t.Errorf("строк = %d, ожидаю 1", n)
		}
	})

	t.Run("пустая ошибка: NULL", func(t *testing.T) {
		payload := `{"payment_id":"` + uuid.NewString() + `","attempts":3}`
		const queue = "payments.new.dlq"

		if err := repo.Save(ctx, queue, []byte(payload), ""); err != nil {
			t.Fatalf("Save: %v", err)
		}
		var gotErr *string
		if err := pool.QueryRow(ctx,
			`SELECT "error" FROM dead_letters WHERE queue = $1 AND payload = $2::jsonb`,
			queue, payload).Scan(&gotErr); err != nil {
			t.Fatalf("строки dead_letters нет: %v", err)
		}
		if gotErr != nil {
			t.Errorf("error = %q, ожидаю NULL", *gotErr)
		}
	})
}
