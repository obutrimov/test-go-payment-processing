package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"payment-processing/internal/repository"
)

type deadLetterRepo struct {
	pool *pgxpool.Pool
}

// NewDeadLetterRepository возвращает реализацию
// repository.DeadLetterRepository.
func NewDeadLetterRepository(pool *pgxpool.Pool) repository.DeadLetterRepository {
	return &deadLetterRepo{pool: pool}
}

// Save атомарно записывает письмо в мёртвый шлюз в одной транзакции:
// INSERT (queue, payload, error) и commit. Пустая строка ошибки
// сохраняется как NULL (колонка error TEXT NULL; DLQ-хендлер передаёт
// непустой текст).
func (r *deadLetterRepo) Save(ctx context.Context, queue string, payload []byte, errMsg string) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("save dead letter: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op после Commit

	var errCol any
	if errMsg != "" {
		errCol = errMsg
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO dead_letters (queue, payload, error)
		VALUES ($1, $2, $3)`, queue, payload, errCol); err != nil {
		return fmt.Errorf("save dead letter: insert: %w", err)
	}
	return tx.Commit(ctx)
}
