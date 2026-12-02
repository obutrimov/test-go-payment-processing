package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"payment-processing/internal/repository"
)

type outboxRepo struct {
	pool *pgxpool.Pool
}

// NewOutboxRepository возвращает реализацию repository.OutboxRepository.
func NewOutboxRepository(pool *pgxpool.Pool) repository.OutboxRepository {
	return &outboxRepo{pool: pool}
}

// RelayBatch публикует батч записей outbox в одной транзакции:
// SELECT ... ORDER BY created_at LIMIT $1 FOR UPDATE SKIP LOCKED
// безопасно для нескольких реплик релеев. Пустой outbox — (0, nil).
// Для каждой записи внутри открытой транзакции вызывается publish:
// ошибка публикации логируется, запись остаётся в outbox (будет
// повторена в следующем цикле), батч продолжается; успешная публикация
// — DELETE записи. Один commit на весь батч; возврат — число удалённых.
// Возвращаемая ошибка — только сбой хранилища (SELECT/DELETE/commit):
// ошибки публикации в ошибку батча не преобразуются. Гарантия доставки
// at-least-once: если commit не сработает после успешных публикаций,
// сообщения будут доставлены повторно.
func (r *outboxRepo) RelayBatch(ctx context.Context, limit int, publish func(ctx context.Context, topic string, payload []byte) error) (int, error) {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, fmt.Errorf("relay batch: begin tx: %w", err)
	}

	rows, err := tx.Query(ctx, `
		SELECT id, topic, payload
		FROM outbox
		ORDER BY created_at
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		_ = tx.Rollback(ctx)
		return 0, fmt.Errorf("relay batch: query: %w", err)
	}

	var batch []struct {
		id      uuid.UUID
		topic   string
		payload []byte
	}
	for rows.Next() {
		var m struct {
			id      uuid.UUID
			topic   string
			payload []byte
		}
		if err := rows.Scan(&m.id, &m.topic, &m.payload); err != nil {
			rows.Close()
			_ = tx.Rollback(ctx)
			return 0, fmt.Errorf("relay batch: scan: %w", err)
		}
		batch = append(batch, m)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		_ = tx.Rollback(ctx)
		return 0, fmt.Errorf("relay batch: rows: %w", err)
	}
	rows.Close()

	if len(batch) == 0 {
		_ = tx.Rollback(ctx)
		return 0, nil
	}
	slog.Info("Found messages in outbox to relay", "count", len(batch))

	var removedIDs []uuid.UUID
	for _, m := range batch {
		if err := publish(ctx, m.topic, m.payload); err != nil {
			slog.Error("Failed to publish message, will be retried later", "topic", m.topic, "error", err)
			continue
		}
		removedIDs = append(removedIDs, m.id)
	}
	if len(removedIDs) > 0 {
		// Удаление успешных публикаций одним батчевым DELETE вместо
		// построчного: меньше раундов до БД внутри транзакции.
		if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, removedIDs); err != nil {
			_ = tx.Rollback(ctx)
			return 0, fmt.Errorf("relay batch: delete: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("relay batch: commit: %w", err)
	}
	return len(removedIDs), nil
}
