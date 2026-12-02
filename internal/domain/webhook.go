package domain

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// DeliveryStatus — статус доставки вебхука. Каноническое значение — UPPERCASE
// (представление в БД), в JSON — lowercase (тот же маппинг, что у PaymentStatus).
type DeliveryStatus string

const (
	DeliveryStatusPending DeliveryStatus = "PENDING"
	DeliveryStatusSent    DeliveryStatus = "SENT"
	DeliveryStatusFailed  DeliveryStatus = "FAILED"
)

var allDeliveryStatuses = []DeliveryStatus{DeliveryStatusPending, DeliveryStatusSent, DeliveryStatusFailed}

// Valid — входит ли статус в набор PENDING/SENT/FAILED.
func (s DeliveryStatus) Valid() bool { return slices.Contains(allDeliveryStatuses, s) }

func (s DeliveryStatus) String() string { return string(s) }

func (s DeliveryStatus) MarshalJSON() ([]byte, error) {
	return json.Marshal(strings.ToLower(string(s)))
}

// UnmarshalJSON принимает только lowercase-представление из JSON
// (UPPERCASE/смешанный регистр отклоняется, как в эталоне).
func (s *DeliveryStatus) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed := DeliveryStatus(strings.ToUpper(raw))
	if !parsed.Valid() || raw != strings.ToLower(string(parsed)) {
		return fmt.Errorf("%w: %q", ErrInvalidDeliveryStatus, raw)
	}
	*s = parsed
	return nil
}

// WebhookDelivery — сущность таблицы webhook_deliveries: запись создаётся при
// завершении платежа (complete_if_pending), релей доставляет вебхук с ретраями.
type WebhookDelivery struct {
	ID            uuid.UUID
	PaymentID     uuid.UUID
	URL           string
	Payload       json.RawMessage
	Status        DeliveryStatus
	Attempts      int
	NextAttemptAt time.Time
	CreatedAt     time.Time
	SentAt        *time.Time
}
