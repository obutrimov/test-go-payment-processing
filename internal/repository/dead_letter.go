package repository

import "context"

// DeadLetterRepository — письма в мёртвый шлюз (таблица dead_letters):
// сообщения, не обработанные после исчерпания ретраев.
type DeadLetterRepository interface {
	// Save атомарно записывает письмо в мёртвый шлюз в одной
	// транзакции: INSERT (queue, payload, error) и commit.
	Save(ctx context.Context, queue string, payload []byte, errMsg string) error
}
