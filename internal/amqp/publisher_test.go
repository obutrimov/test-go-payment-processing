package amqp

import (
	"context"
	"errors"
	"testing"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
)

// TestWaitConfirmClosedChannel — закрытый канал confirms (AMQP-канал
// закрыт во время ожидания подтверждения): ошибка закрытия, возврат
// за конечное время, без busy-loop на закрытом канале.
func TestWaitConfirmClosedChannel(t *testing.T) {
	confirms := make(chan amqp091.Confirmation)
	close(confirms)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	err := waitConfirm(ctx, confirms, 1)
	elapsed := time.Since(start)

	if !errors.Is(err, amqp091.ErrClosed) {
		t.Fatalf("ожидаю ошибку обёртку amqp091.ErrClosed, получила %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("ожидание закрытого канала заняло %v — похоже на busy-loop/зависание", elapsed)
	}
}

// TestWaitConfirmTimeout — брокер не подтверждает: по таймауту
// ожидания — ошибка контекста, а не вечное ожидание.
func TestWaitConfirmTimeout(t *testing.T) {
	confirms := make(chan amqp091.Confirmation, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := waitConfirm(ctx, confirms, 1)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ожидаю context.DeadlineExceeded, получила %v", err)
	}
	if elapsed > time.Second {
		t.Fatalf("таймаут подтверждения занял %v — ожидалось ~100мс", elapsed)
	}
}

// TestWaitConfirmStaleTagSkipped — устаревшие confirms (тег меньший,
// чем ожидаемый) пропускаются; подтверждение своего тега — nil.
func TestWaitConfirmStaleTagSkipped(t *testing.T) {
	confirms := make(chan amqp091.Confirmation, 3)
	confirms <- amqp091.Confirmation{DeliveryTag: 1, Ack: true} // устаревшее
	confirms <- amqp091.Confirmation{DeliveryTag: 2, Ack: true} // ожидаемое

	err := waitConfirm(context.Background(), confirms, 2)
	if err != nil {
		t.Fatalf("ожидаю nil после пропуска устаревшего confirm, получила %v", err)
	}
}

// TestWaitConfirmNack — отказ брокера (Ack=false) — ошибка.
func TestWaitConfirmNack(t *testing.T) {
	confirms := make(chan amqp091.Confirmation, 1)
	confirms <- amqp091.Confirmation{DeliveryTag: 5, Ack: false}

	err := waitConfirm(context.Background(), confirms, 5)
	if err == nil {
		t.Fatal("ожидаю ошибку при nack от брокера, получили nil")
	}
}
