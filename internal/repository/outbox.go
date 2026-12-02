package repository

import "context"

// OutboxRepository — outbox (Transactional Outbox) для публикации
// сообщений в брокер релеем.
type OutboxRepository interface {
	// RelayBatch публикует батч записей outbox в одну транзакцию:
	// SELECT ... ORDER BY created_at LIMIT :limit FOR UPDATE SKIP LOCKED
	// (безопасно для нескольких реплик релеев). Пустой outbox — (0, nil).
	// Для каждой записи внутри открытой транзакции вызывается publish:
	// ошибка публикации — запись остаётся в outbox (будет повторена в
	// следующем цикле), батч продолжается; успешная публикация — запись
	// удаляется. Один commit на весь батч. Возвращает число удалённых
	// записей.
	//
	// Возвращаемая ошибка — только сбой хранилища (SELECT/DELETE/commit);
	// ошибки публикации в ошибку батча не преобразуются. Гарантия доставки
	// at-least-once: если commit не сработает после успешных публикаций,
	// сообщения будут доставлены повторно.
	RelayBatch(ctx context.Context, limit int, publish func(ctx context.Context, topic string, payload []byte) error) (int, error)
}
