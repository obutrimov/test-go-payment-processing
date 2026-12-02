package amqp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	amqp091 "github.com/rabbitmq/amqp091-go"
)

// DeliveryAction — исход обработки доставки; определяет, как
// сообщение будет подтверждено (спецификация §6, §10).
type DeliveryAction int

const (
	// ActionAck — сообщение обработано: Ack.
	ActionAck DeliveryAction = iota
	// ActionNack — сообщение обработано быть не может и повторяться
	// не будет: Nack(requeue=false), через DLX сообщение уходит в
	// DLQ.
	ActionNack
	// ActionRequeue — остановка consumer'а (отзыв ctx): Nack
	// (requeue=true), брокер передоставит сообщение.
	ActionRequeue
)

func (a DeliveryAction) String() string {
	switch a {
	case ActionAck:
		return "ack"
	case ActionNack:
		return "nack"
	case ActionRequeue:
		return "requeue"
	default:
		return fmt.Sprintf("delivery-action-%d", int(a))
	}
}

// Handler — обработка одной доставки; возвращаемое значение определяет
// подтверждение сообщения.
type Handler func(ctx context.Context, d amqp091.Delivery) DeliveryAction

// Consumer — потребление сообщений из очереди: channel QoS, поток
// доставок, ограниченный пул воркеров (спецификация §14.2).
type Consumer struct {
	ch  *amqp091.Channel
	log *slog.Logger
}

// NewConsumer создаёт Consumer на отдельном канале.
func NewConsumer(conn *Connection, log *slog.Logger) (*Consumer, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	return &Consumer{ch: ch, log: log}, nil
}

// Consume подписывается на очередь и обрабатывает доставки пулом из
// concurrency воркеров до отмены ctx. prefetch — channel QoS: максимум
// неподтверждённых сообщений, доставляемых этому consumer'у (положительное
// число); concurrency < 1 заменяется на 1.
//
// При нормальной отмене ctx возвращает nil: недоставленные сообщения
// брокер передоставит после закрытия канала. Если поток доставок
// оборван (срыв соединения), возвращает ошибку — вызывающий должен
// переподключиться.
func (c *Consumer) Consume(ctx context.Context, queue, consumerName string, prefetch, concurrency int, handler Handler) error {
	if prefetch <= 0 {
		return fmt.Errorf("amqp: consume %q: prefetch must be positive, got %d", queue, prefetch)
	}
	if concurrency < 1 {
		concurrency = 1
	}

	if err := c.ch.Qos(prefetch, 0, false); err != nil {
		return fmt.Errorf("amqp: consume %q: QoS: %w", queue, err)
	}
	deliveries, err := c.ch.Consume(queue, consumerName, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("amqp: consume %q: %w", queue, err)
	}

	jobs := make(chan amqp091.Delivery, concurrency)
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range jobs {
				c.processDelivery(ctx, d, handler)
			}
		}()
	}

	feedDone := make(chan struct{})
	feedErr := make(chan error, 1)
	go func() {
		defer close(feedDone)
		// Канал ошибок закрывается при выходе feeder'а (после возможной
		// отправки): Consume не заблокируется на пустом открытом
		// канале при штатной отмене ctx (feeder уходит без отправки).
		defer close(feedErr)
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-deliveries:
				if !ok {
					feedErr <- fmt.Errorf("amqp: consume %q: delivery channel closed", queue)
					return
				}
				// Без ветки ctx.Done(): сообщение, уже полученное
				// от брокера, обязано дойти до воркера (дрейн
				// in-flight при остановке, спецификация §14.2) —
				// воркеры читают jobs до его закрытия, поэтому
				// отправка не может заблокироваться.
				jobs <- d
			}
		}
	}()

	<-feedDone
	close(jobs)
	wg.Wait()

	// feedErr уже закрыт feeder'ом (до закрытия feedDone): ошибка —
	// оборван поток доставок; закрытый пустой канал — штатная
	// отмена ctx, возвращаем nil.
	select {
	case err := <-feedErr:
		return err
	default:
		return nil
	}
}

// processDelivery — одна доставка с recover вокруг handler'а: паника
// в одном сообщении не убивает воркер (и процесс) — сообщение
// Nack'ится без requeue (через DLX в DLQ, сохранится в dead_letters,
// не потеряется; немедленный requeue дал бы горячий цикл при
// детерминированной панике), воркер продолжает.
func (c *Consumer) processDelivery(ctx context.Context, d amqp091.Delivery, handler Handler) {
	defer func() {
		if p := recover(); p != nil {
			c.log.Error("Handler panicked, moving message to DLQ",
				"delivery_tag", d.DeliveryTag, "panic", p)
			if err := d.Nack(false, false); err != nil && ctx.Err() == nil {
				c.log.Error("Failed to nack message after handler panic",
					"delivery_tag", d.DeliveryTag, "error", err)
			}
		}
	}()
	c.acknowledge(ctx, d, handler(ctx, d))
}

// acknowledge — подтверждение доставки по действию. Ошибка на
// уже закрытом канале (остановка) не логируется, если ctx отменён.
func (c *Consumer) acknowledge(ctx context.Context, d amqp091.Delivery, action DeliveryAction) {
	var err error
	switch action {
	case ActionAck:
		err = d.Ack(false)
	case ActionNack:
		err = d.Nack(false, false)
	case ActionRequeue:
		err = d.Nack(false, true)
	default:
		// Неизвестное действие: Nack без requeue, чтобы сообщение
		// не зависло (уходит в DLQ через DLX).
		err = d.Nack(false, false)
	}
	if err == nil || ctx.Err() != nil {
		return
	}
	c.log.Error("Failed to acknowledge message",
		"delivery_tag", d.DeliveryTag, "action", action, "error", err)
}

// Close закрывает канал consumer'а.
func (c *Consumer) Close() error {
	if err := c.ch.Close(); err != nil && !errors.Is(err, amqp091.ErrClosed) {
		return fmt.Errorf("amqp: close consumer channel: %w", err)
	}
	return nil
}
