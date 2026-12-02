package amqp

import (
	"context"
	"fmt"

	amqp091 "github.com/rabbitmq/amqp091-go"

	"payment-processing/internal/service"
)

// Имена очередей (спецификация §5). QueuePaymentNew переиспользует
// константу темы outbox из сервисного слоя, строка не дублируется.
const (
	QueuePaymentNew   = service.TopicPaymentNew
	QueuePaymentRetry = service.TopicPaymentNew + ".retry"
	QueuePaymentDLQ   = service.TopicPaymentNew + ".dlq"
)

// DeclareTopology объявляет топологию RabbitMQ (спецификация §5) на
// отдельном канале:
//   - payments.new — durable, DLX "" -> payments.new.dlq;
//   - payments.new.dlq — durable;
//   - payments.new.retry — durable, DLX "" -> payments.new; по
//     истечении per-message TTL RabbitMQ возвращает сообщение в
//     payments.new.
//
// Все очереди — через default exchange (""), публикация — по имени
// очереди как routing key.
func DeclareTopology(ctx context.Context, conn *Connection) error {
	// amqp091 не принимает ctx в DeclareQueue, поэтому только
	// предпроверка: не объявляем топологию во время остановки.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("amqp: declare topology: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	queues := []struct {
		name      string
		arguments amqp091.Table
	}{
		{
			name: QueuePaymentNew,
			arguments: amqp091.Table{
				"x-dead-letter-exchange":    "",
				"x-dead-letter-routing-key": QueuePaymentDLQ,
			},
		},
		{name: QueuePaymentDLQ},
		{
			name: QueuePaymentRetry,
			arguments: amqp091.Table{
				"x-dead-letter-exchange":    "",
				"x-dead-letter-routing-key": QueuePaymentNew,
			},
		},
	}

	for _, q := range queues {
		if _, err := ch.QueueDeclare(q.name, true, false, false, false, q.arguments); err != nil {
			return fmt.Errorf("amqp: declare queue %q: %w", q.name, err)
		}
	}
	return nil
}
