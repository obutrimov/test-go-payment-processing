package amqp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

// requireIntegration — пропуск теста, если флаг RUN_INTEGRATION_TESTS не
// задан: гейт обязан проходить без PostgreSQL и RabbitMQ.
func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("RUN_INTEGRATION_TESTS") != "1" {
		t.Skip("интеграционный тест: задайте RUN_INTEGRATION_TESTS=1 для запуска")
	}
}

// testAMQPURL — из TEST_AMQP_URL; дефолт — rabbitmq из docker-compose
// (user/password@rabbitmq:5672).
func testAMQPURL() string {
	if u := os.Getenv("TEST_AMQP_URL"); u != "" {
		return u
	}
	return "amqp://user:password@rabbitmq:5672"
}

// connectAMQP — соединение с тестовым брокером.
func connectAMQP(t *testing.T) *Connection {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	conn, err := Connect(ctx, testAMQPURL(), log)
	if err != nil {
		t.Fatalf("подключение к RabbitMQ: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// TestConnectReady — флаг готовности: true после успешного подключения,
// false после Close (regression: /readyz обязан не отдавать 200 на
// закрытом/отключённом соединении).
func TestConnectReady(t *testing.T) {
	requireIntegration(t)

	t.Run("Ready после Connect", func(t *testing.T) {
		conn := connectAMQP(t)
		if !conn.Ready() {
			t.Fatal("после Connect Ready = false, ожидаю true")
		}
	})

	t.Run("не готов после Close", func(t *testing.T) {
		conn := connectAMQP(t)
		if !conn.Ready() {
			t.Fatal("до Close Ready = false, ожидаю true")
		}
		if err := conn.Close(); err != nil {
			t.Fatalf("закрытие соединения: %v", err)
		}
		if conn.Ready() {
			t.Fatal("после Close Ready = true, ожидаю false")
		}
	})
}

func TestDeclareTopology(t *testing.T) {
	requireIntegration(t)
	conn := connectAMQP(t)
	ctx := context.Background()

	if err := DeclareTopology(ctx, conn); err != nil {
		t.Fatalf("объявление топологии: %v", err)
	}
	// повторное объявление обязано быть идемпотентным
	if err := DeclareTopology(ctx, conn); err != nil {
		t.Fatalf("повторное объявление топологии: %v", err)
	}

	// amqp091-go v1.16 не отдаёт свойства очереди при пассивном объявлении,
	// поэтому durability и аргументы проверяются через реакцию брокера:
	// повторное объявление с теми же параметрами проходит, с другими —
	// PRECONDITION_FAILED.
	queues := []struct {
		name      string
		arguments amqp091.Table
	}{
		{QueuePaymentNew, amqp091.Table{"x-dead-letter-exchange": "", "x-dead-letter-routing-key": QueuePaymentDLQ}},
		{QueuePaymentDLQ, nil},
		{QueuePaymentRetry, amqp091.Table{"x-dead-letter-exchange": "", "x-dead-letter-routing-key": QueuePaymentNew}},
	}
	for _, q := range queues {
		t.Run(q.name, func(t *testing.T) {
			// повторное объявление с идентичными параметрами — проходит
			okCh, err := conn.Channel()
			if err != nil {
				t.Fatalf("открытие канала: %v", err)
			}
			if _, err := okCh.QueueDeclare(q.name, true, false, false, false, q.arguments); err != nil {
				t.Fatalf("повторное объявление с теми же параметрами: %v", err)
			}
			_ = okCh.Close()

			// другая durability — брокер отклоняет (топология объявляет durable)
			declareExpectReject(t, conn, q.name, false, q.arguments)
			// другие аргументы DLX — брокер отклоняет
			wrong := amqp091.Table{"x-dead-letter-exchange": "amq.direct", "x-dead-letter-routing-key": "nonexistent"}
			declareExpectReject(t, conn, q.name, true, wrong)
		})
	}

	t.Run("ctx отменён: ошибка до объявления", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if err := DeclareTopology(cancelled, conn); !errors.Is(err, context.Canceled) {
			t.Fatalf("ожидаю context.Canceled, получила %v", err)
		}
	})
}

// declareExpectReject — объявление очереди с несоответствующими параметрами
// на отдельном канале (брокер закрывает канал после 406, поэтому канал
// переиспользовать нельзя): ошибка обязана быть PRECONDITION_FAILED (406) —
// то есть брокер отклонил именно параметры, а не канал.
func declareExpectReject(t *testing.T, conn *Connection, name string, durable bool, args amqp091.Table) {
	t.Helper()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("открытие канала: %v", err)
	}
	defer ch.Close()
	_, err = ch.QueueDeclare(name, durable, false, false, false, args)
	var amqpErr *amqp091.Error
	if !errors.As(err, &amqpErr) || amqpErr.Code != 406 {
		t.Fatalf("ожидаю PRECONDITION_FAILED (406) при объявлении с другими параметрами, получила %v", err)
	}
}

// TestPublishConsumeRoundtrip — публикация с publisher confirms и чтение
// с ручным ack на уникальной очереди (non-durable, auto-delete).
func TestPublishConsumeRoundtrip(t *testing.T) {
	requireIntegration(t)
	conn := connectAMQP(t)
	ctx := context.Background()

	queue := "it-roundtrip-" + uuid.NewString()
	declCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("открытие канала: %v", err)
	}
	defer declCh.Close()
	if _, err := declCh.QueueDeclare(queue, false, true, false, false, nil); err != nil {
		t.Fatalf("объявление очереди: %v", err)
	}

	pub, err := NewPublisher(conn, defaultConfirmTimeout)
	if err != nil {
		t.Fatalf("создание издателя: %v", err)
	}
	defer pub.Close()

	payload := []byte(`{"payment_id":"` + uuid.NewString() + `","attempts":0}`)
	if err := pub.Publish(ctx, queue, payload, true, ""); err != nil {
		t.Fatalf("публикация (confirm не получен): %v", err)
	}

	consumeCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("открытие канала: %v", err)
	}
	defer consumeCh.Close()
	if err := consumeCh.Qos(1, 0, false); err != nil {
		t.Fatalf("QoS: %v", err)
	}
	deliveries, err := consumeCh.Consume(queue, "it-roundtrip-consumer", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("подписка на очередь: %v", err)
	}

	var d amqp091.Delivery
	// сообщение уже подтверждено брокером — доставка ожидается; дедлайн —
	// защита от зависшего теста, а не задержка.
	select {
	case d = <-deliveries:
	case <-time.After(10 * time.Second):
		t.Fatal("сообщение не доставлено за 10 секунд")
	}
	if !bytes.Equal(d.Body, payload) {
		t.Errorf("body = %s, ожидаю %s", d.Body, payload)
	}
	if d.ContentType != "application/json" {
		t.Errorf("content-type = %q, ожидаю application/json", d.ContentType)
	}
	if d.DeliveryMode != amqp091.Persistent {
		t.Errorf("delivery-mode = %d, ожидаю %d (persistent)", d.DeliveryMode, amqp091.Persistent)
	}

	if err := d.Ack(false); err != nil {
		t.Fatalf("ручной ack: %v", err)
	}
	q, err := consumeCh.QueueDeclarePassive(queue, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("пассивное объявление очереди: %v", err)
	}
	if q.Messages != 0 {
		t.Errorf("сообщений в очереди после ack = %d, ожидаю 0", q.Messages)
	}
}

// TestPublishOnClosedConnection — закрытие соединения до Publish
// (канал издателя и его confirms-канал закрываются вместе с ним):
// Publish обязан вернуть ошибку за конечное время, без busy-loop.
func TestPublishOnClosedConnection(t *testing.T) {
	requireIntegration(t)
	conn := connectAMQP(t)

	pub, err := NewPublisher(conn, defaultConfirmTimeout)
	if err != nil {
		t.Fatalf("создание издателя: %v", err)
	}
	defer pub.Close()

	// Закрываем соединение: AMQP-канал издателя и его confirms-канал
	// закрываются вместе с ним (amqp091-go: confirms.Close при
	// закрытии канала).
	if err := conn.Close(); err != nil {
		t.Fatalf("закрытие соединения: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	start := time.Now()
	err = pub.Publish(ctx, QueuePaymentNew, []byte(`{}`), false, "")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("ожидаю ошибку публикации на закрытом соединении, получила nil")
	}
	if elapsed > 5*time.Second {
		t.Fatalf("Publish на закрытом соединении занял %v — похоже на busy-loop/зависание", elapsed)
	}
}

// TestPublishWithExpiration — публикация с per-message TTL на живом
// брокере: expiration — строка целого числа миллисекунд ("2000").
// Неверный формат (например, «2000ms») брокер отклоняет с
// PRECONDITION_FAILED (406) и закрытием канала. Уникальная
// auto-delete очередь, а не payments.new.retry: протухшее
// persistent-сообщение с DLX осталось бы в payments.new и
// загрязнило бы реальные очереди.
func TestPublishWithExpiration(t *testing.T) {
	requireIntegration(t)
	conn := connectAMQP(t)
	ctx := context.Background()

	queue := "it-ttl-" + uuid.NewString()
	declCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("открытие канала: %v", err)
	}
	defer declCh.Close()
	if _, err := declCh.QueueDeclare(queue, false, true, false, false, nil); err != nil {
		t.Fatalf("объявление очереди: %v", err)
	}

	pub, err := NewPublisher(conn, defaultConfirmTimeout)
	if err != nil {
		t.Fatalf("создание издателя: %v", err)
	}
	defer pub.Close()

	payload := []byte(`{"payment_id":"` + uuid.NewString() + `","attempts":0}`)
	if err := pub.Publish(ctx, queue, payload, true, "2000"); err != nil {
		t.Fatalf("публикация с expiration «2000» (целые мс, без «ms»): %v", err)
	}

	// Брокер принял сообщение (confirm получен) — оно уже в очереди.
	q, err := declCh.QueueDeclarePassive(queue, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("пассивное объявление очереди: %v", err)
	}
	if q.Messages != 1 {
		t.Fatalf("сообщений в очереди = %d, ожидаю 1", q.Messages)
	}

	// По истечении TTL (2с) сообщение истекает; auto-delete очередь
	// опустеет. Дедлайн 15с — защита от зависшего теста.
	var got int
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		q, err = declCh.QueueDeclarePassive(queue, false, false, false, false, nil)
		if err != nil {
			t.Fatalf("пассивное объявление очереди: %v", err)
		}
		got = q.Messages
		if got == 0 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if got != 0 {
		t.Errorf("сообщение не истекло по TTL за 15с (в очереди %d)", got)
	}
}

// TestConsumeCtxCancelReturns — штатная отмена ctx: Consume
// возвращает nil за конечное время (регрессия на зависание
// в цикле ожидания feeder'а).
func TestConsumeCtxCancelReturns(t *testing.T) {
	requireIntegration(t)
	conn := connectAMQP(t)

	queue := "it-cancel-" + uuid.NewString()
	declCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("открытие канала: %v", err)
	}
	defer declCh.Close()
	if _, err := declCh.QueueDeclare(queue, false, true, false, false, nil); err != nil {
		t.Fatalf("объявление очереди: %v", err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c, err := NewConsumer(conn, log)
	if err != nil {
		t.Fatalf("создание consumer'а: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = c.Consume(ctx, queue, "it-cancel-consumer", 1, 2,
		func(context.Context, amqp091.Delivery) DeliveryAction { return ActionAck })
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("ожидаю nil при штатной отмене ctx, получила %v", err)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("Consume не вернулся за конечное время после отмены ctx: %v", elapsed)
	}
}
