package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// DeadLetter — сущность таблицы dead_letters: сообщение из DLQ, не обработанное
// после исчерпания ретраев. Error — текст ошибки (NULL-колонка).
type DeadLetter struct {
	ID        uuid.UUID
	Queue     string
	Payload   json.RawMessage
	Error     *string
	CreatedAt time.Time
}
