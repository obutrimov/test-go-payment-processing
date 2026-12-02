package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Outbox — сущность таблицы outbox (Transactional Outbox): запись создаётся
// в той же транзакции, что и платёж, релей публикует её в брокер.
type Outbox struct {
	ID        uuid.UUID
	Topic     string
	Payload   json.RawMessage
	CreatedAt time.Time
}
