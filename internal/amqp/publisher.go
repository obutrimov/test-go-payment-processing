package amqp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
)

// defaultConfirmTimeout — дефолт ожидания подтверждения брокера
// (env PUBLISH_CONFIRM_TIMEOUT_SECONDS, см. config).
const defaultConfirmTimeout = 10 * time.Second

// Publisher — публикация в очереди с publisher confirms (спецификация
// §10): Publish возвращает только после подтверждения брокером
// сообщения, при его отказе, ошибке, отзыве ctx или таймауте
// ожидания подтверждения (confirmTimeout). Публикации сериализованы
// (канал amqp091 не потокобезопасен, подтверждения упорядочены),
// поэтому подтверждение всегда однозначно сопоставляется сообщению,
// а блокировка освобождается за конечное время — Close() не виснет.
// Логирование ошибок публикации — на стороне вызывающего (как в
// эталоне: репозиторный слой «Failed to publish message...»).
type Publisher struct {
	mu             sync.Mutex
	ch             *amqp091.Channel
	confirms       chan amqp091.Confirmation
	confirmTimeout time.Duration
}

// NewPublisher открывает канал в режиме publisher confirms.
// confirmTimeout — максимальное время ожидания подтверждения
// брокера; <= 0 заменяется на defaultConfirmTimeout (10с).
func NewPublisher(conn *Connection, confirmTimeout time.Duration) (*Publisher, error) {
	if confirmTimeout <= 0 {
		confirmTimeout = defaultConfirmTimeout
	}
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	if err := ch.Confirm(false); err != nil {
		ch.Close()
		return nil, fmt.Errorf("amqp: enable publisher confirms: %w", err)
	}
	p := &Publisher{
		ch:             ch,
		confirms:       make(chan amqp091.Confirmation, 1),
		confirmTimeout: confirmTimeout,
	}
	ch.NotifyPublish(p.confirms)
	return p, nil
}

// Publish публикует payload в очередь (default exchange, routing key —
// имя очереди) и ждёт подтверждения брокера. persistent —
// delivery_mode=2 (сообщение сохраняется в брокере); expiration —
// per-message TTL: строка целого числа миллисекунд, "5000" ("" — без
// TTL; суффикс «ms» брокер отклоняет — PRECONDITION_FAILED).
func (p *Publisher) Publish(ctx context.Context, queue string, payload []byte, persistent bool, expiration string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	deliveryMode := amqp091.Transient
	if persistent {
		deliveryMode = amqp091.Persistent
	}

	// Delivery tag сообщения: счётчик самого канала (у него же
	// корректный откат при ошибке отправки кадра).
	nextTag := p.ch.GetNextPublishSeqNo()

	err := p.ch.PublishWithContext(ctx, "", queue, false, false, amqp091.Publishing{
		DeliveryMode: deliveryMode,
		ContentType:  "application/json",
		Expiration:   expiration,
		Body:         payload,
	})
	if err != nil {
		return fmt.Errorf("amqp: publish to %q: %w", queue, err)
	}

	// Ждём confirm именно этого сообщения с таймаутом: даже если
	// брокер так и не подтвердит публикацию (или канал закрылся),
	// Publish вернётся за конечное время и отпустит блокировку.
	waitCtx, cancel := context.WithTimeout(ctx, p.confirmTimeout)
	defer cancel()
	if err := waitConfirm(waitCtx, p.confirms, nextTag); err != nil {
		return fmt.Errorf("amqp: publish to %q: %w", queue, err)
	}
	return nil
}

// waitConfirm — ожидание подтверждения брокера сообщения с delivery
// tag. Устаревшие confirms (если предыдущая публикация прервана
// отзывом ctx до получения подтверждения) приходят раньше —
// пропускаем их по тегу. Закрытый канал confirms означает закрытый
// AMQP-канал (инициатива брокера, срыв соединения) — возвращаем
// ошибку, а не крутим цикл на закрытом канале.
func waitConfirm(ctx context.Context, confirms <-chan amqp091.Confirmation, tag uint64) error {
	for {
		select {
		case confirm, ok := <-confirms:
			if !ok {
				return fmt.Errorf("publisher confirms channel closed: %w", amqp091.ErrClosed)
			}
			if confirm.DeliveryTag != tag {
				continue
			}
			if !confirm.Ack {
				return fmt.Errorf("broker rejected message (delivery_tag %d)", confirm.DeliveryTag)
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close закрывает канал издателя.
func (p *Publisher) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.ch.Close(); err != nil && !errors.Is(err, amqp091.ErrClosed) {
		return fmt.Errorf("amqp: close publisher channel: %w", err)
	}
	return nil
}
