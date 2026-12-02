// Package backoff — нарастающая пауза между сессиями брокера
// (1с → 30с, ctx-aware), сбрасываемая после успешной сессии.
// Убирает горячий цикл переподключений при стойком сбое после
// успешного dial (конфликт топологии, права доступа).
package backoff

import (
	"context"
	"time"
)

const (
	// Min — начальная (и базовая для сброса) пауза между сессиями.
	Min = time.Second
	// Max — максимальная пауза между сессиями.
	Max = 30 * time.Second
)

// Backoff — текущая величина паузы между сессиями.
type Backoff struct {
	current time.Duration
}

// New возвращает Backoff с начальной паузой Min.
func New() *Backoff {
	return &Backoff{current: Min}
}

// Wait пауза на текущее время с уважением к отмене ctx
// (при отмене возвращает ctx.Err()).
func (b *Backoff) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-time.After(b.current):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Grow удваивает паузу после неуспешной сессии (не выше Max).
func (b *Backoff) Grow() {
	b.current *= 2
	if b.current > Max {
		b.current = Max
	}
}

// Reset возвращает паузу к Min после успешной сессии.
func (b *Backoff) Reset() {
	b.current = Min
}
