package amqp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"
	"golang.org/x/sync/errgroup"
)

// fakeAcknowledger — amqp091.Acknowledger для юнит-тестов: фиксирует
// Ack/Nack без живого брокера.
type fakeAcknowledger struct {
	mu    sync.Mutex
	acks  []uint64
	nacks []uint64
}

func (f *fakeAcknowledger) Ack(tag uint64, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acks = append(f.acks, tag)
	return nil
}

func (f *fakeAcknowledger) Nack(tag uint64, _, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nacks = append(f.nacks, tag)
	return nil
}

func (f *fakeAcknowledger) Reject(_ uint64, _ bool) error {
	return errors.New("неожиданный вызов Reject")
}

func (f *fakeAcknowledger) snapshot() (acks, nacks []uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uint64(nil), f.acks...), append([]uint64(nil), f.nacks...)
}

func newTestConsumer() *Consumer {
	return &Consumer{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// TestProcessDeliveryPanicRecover — паника в handler'е: воркер не
// умирает, сообщение Nack'ится без requeue (через DLX в DLQ — не
// потеряется), следующая доставка обрабатывается.
func TestProcessDeliveryPanicRecover(t *testing.T) {
	ack := &fakeAcknowledger{}
	c := newTestConsumer()

	// processDelivery не должен пропустить панику наружу.
	c.processDelivery(context.Background(),
		amqp091.Delivery{DeliveryTag: 1, Body: []byte("bad"), Acknowledger: ack},
		func(_ context.Context, _ amqp091.Delivery) DeliveryAction {
			panic("эмуляция паники handler'а")
		})

	acks, nacks := ack.snapshot()
	if len(acks) != 0 {
		t.Errorf("паникующее сообщение было ack-нуто: %v", acks)
	}
	if len(nacks) != 1 || nacks[0] != 1 {
		t.Fatalf("nacks = %v, ожидаю один Nack tag=1 (без requeue — в DLQ)", nacks)
	}

	// Воркер жив: следующая доставка ack-нутся.
	c.processDelivery(context.Background(),
		amqp091.Delivery{DeliveryTag: 2, Body: []byte("ok"), Acknowledger: ack},
		func(_ context.Context, _ amqp091.Delivery) DeliveryAction { return ActionAck })

	acks, _ = ack.snapshot()
	if len(acks) != 1 || acks[0] != 2 {
		t.Errorf("acks = %v, ожидаю ack второго сообщения", acks)
	}
}

// TestWorkerLoopSurvivesPanic — цикл воркера (как в Consume): паника
// одного сообщения не роняет и не вешает воркер, последующие
// сообщения обрабатываются.
func TestWorkerLoopSurvivesPanic(t *testing.T) {
	ack := &fakeAcknowledger{}
	c := newTestConsumer()
	jobs := make(chan amqp091.Delivery, 3)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for d := range jobs {
			c.processDelivery(context.Background(), d, func(_ context.Context, dl amqp091.Delivery) DeliveryAction {
				if dl.DeliveryTag == 1 {
					panic("эмуляция паники handler'а")
				}
				return ActionAck
			})
		}
	}()

	jobs <- amqp091.Delivery{DeliveryTag: 1, Body: []byte("bad"), Acknowledger: ack}
	jobs <- amqp091.Delivery{DeliveryTag: 2, Body: []byte("ok"), Acknowledger: ack}
	jobs <- amqp091.Delivery{DeliveryTag: 3, Body: []byte("ok"), Acknowledger: ack}
	close(jobs)
	wg.Wait()

	acks, nacks := ack.snapshot()
	if len(acks) != 2 {
		t.Errorf("acks = %v, ожидаю 2 (сообщения 2 и 3)", acks)
	}
	if len(nacks) != 1 || nacks[0] != 1 {
		t.Errorf("nacks = %v, ожидаю Nack только паникующего сообщения", nacks)
	}
}

// TestConsumeErrgroupFailureCancelsOther — связка из runCycle consumer'а:
// два Consume под ctx errgroup, отказ одной подписки отменяет вторую
// (runCtx) и сессия завершается без внешнего сигнала.
func TestConsumeErrgroupFailureCancelsOther(t *testing.T) {
	requireIntegration(t)
	conn := connectAMQP(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	queue := "it-errgroup-" + uuid.NewString()
	declCh, err := conn.Channel()
	if err != nil {
		t.Fatalf("открытие канала: %v", err)
	}
	defer declCh.Close()
	if _, err := declCh.QueueDeclare(queue, false, true, false, false, nil); err != nil {
		t.Fatalf("объявление очереди: %v", err)
	}

	healthy, err := NewConsumer(conn, log)
	if err != nil {
		t.Fatalf("создание consumer'а: %v", err)
	}
	defer healthy.Close()

	// «Слабая» подписка: канал закрыт до Consume — Qos вернёт ошибку,
	// Consume вернёт её немедленно (реальный аналог — сбой подписки:
	// конфликт топологии/прав, закрытие канала брокером).
	broken, err := NewConsumer(conn, log)
	if err != nil {
		t.Fatalf("создание consumer'а: %v", err)
	}
	if err := broken.Close(); err != nil {
		t.Fatalf("закрытие канала: %v", err)
	}

	handler := func(context.Context, amqp091.Delivery) DeliveryAction { return ActionAck }

	// Та же связка, что в runCycle: errgroup.WithContext, runCtx в оба
	// Consume.
	g, runCtx := errgroup.WithContext(context.Background())
	g.Go(func() error {
		if err := healthy.Consume(runCtx, queue, "it-errgroup-healthy", 1, 1, handler); err != nil {
			return fmt.Errorf("consume healthy: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		if err := broken.Consume(runCtx, queue, "it-errgroup-broken", 1, 1, handler); err != nil {
			return fmt.Errorf("consume broken: %w", err)
		}
		return nil
	})

	done := make(chan error, 1)
	go func() { done <- g.Wait() }()

	// Сессия обязана завершиться сама (без отмены ctx): отказ одной
	// подписки отменяет вторую. Дедлайн 10с — защита от зависшего теста.
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("ожидаю ошибку сессии (отказ подписки), получила nil")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("здоровая подписка не отменена отказом соседней: сессия не завершилась")
	}
}
