package repository

import (
	"context"

	"github.com/google/uuid"

	"payment-processing/internal/domain"
)

// WebhookDeliveryRepository — доставки вебхуков (таблица
// webhook_deliveries).
type WebhookDeliveryRepository interface {
	// FetchDue выбирает батч доставок, срок которых наступил, и закрепляет
	// их за этой репликой в одной транзакции: SELECT ... WHERE
	// status='PENDING' AND next_attempt_at <= NOW() ORDER BY created_at
	// LIMIT :limit FOR UPDATE SKIP LOCKED + продление аренды выбранных
	// строк (next_attempt_at = NOW() + аренда, аренда =
	// WEBHOOK_HTTP_TIMEOUT + 5с) + COMMIT. Пока действует аренда, другие
	// реплики не берут те же строки; истечение аренды возвращает строку в
	// выборку, если доставка не завершена (at-least-once). Маркировка
	// исхода выполняется отдельными короткими транзакциями по PK.
	// Нечего доставлять — пустой срез, без ошибки.
	FetchDue(ctx context.Context, limit int) ([]domain.WebhookDelivery, error)

	// MarkSent помечает доставку выполненной отдельной короткой
	// транзакцией: UPDATE status='SENT', sent_at=NOW() WHERE
	// id AND status='PENDING'. 0 обновлённых строк — не ошибка: доставка
	// могла быть уже отправлена другой репликой после истечения аренды.
	MarkSent(ctx context.Context, id uuid.UUID) error

	// RecordFailure фиксирует неудачную попытку доставки отдельной
	// короткой транзакцией (только для строк PENDING): attempts += 1; если
	// attempts достигли максимума (конфиг WEBHOOK_MAX_ATTEMPTS) —
	// status='FAILED' (терминально, ретраев больше не будет); иначе
	// next_attempt_at = NOW() + min(2.0 * 2^attempts, 60.0) сек, где
	// attempts — значение после инкремента (повтор через 4с, затем 8с,
	// 16с, 32с). Отсутствующая запись или уже завершённая доставка —
	// no-op без ошибки.
	RecordFailure(ctx context.Context, id uuid.UUID) error
}
