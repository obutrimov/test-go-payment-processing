// Package amqp — работа с RabbitMQ (amqp091): подключение с ретраями,
// объявление топологии, публикация с publisher confirms и потребление
// сообщений с QoS и пулом воркеров.
package amqp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
)

// Параметры цикла подключения (эталон relay, спецификация §8): до
// 10 попыток, линейный backoff 5*attempt секунд (5, 10, ..., 50).
const (
	maxConnectRetries = 10
	connectRetryBase  = 5 * time.Second
	dialTimeout       = 10 * time.Second
)

// Connection — соединение с RabbitMQ с флагом готовности для health-
// эндпоинта /readyz (спецификация §14.1).
type Connection struct {
	conn  *amqp091.Connection
	ready atomic.Bool
}

// Connect подключается к RabbitMQ с ретраями: до maxConnectRetries
// попыток, линейный backoff 5*attempt секунд, с уважением к отзыву ctx.
// При успешном подключении флаг готовности устанавливается в true.
func Connect(ctx context.Context, url string, log *slog.Logger) (*Connection, error) {
	dialer := &net.Dialer{Timeout: dialTimeout}
	cfg := amqp091.Config{Dial: dialer.Dial}
	var lastErr error
	for attempt := 1; attempt <= maxConnectRetries; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("amqp: connect: %w", ctxErr)
		}

		conn, err := dialWithCtx(ctx, url, cfg)
		if err == nil {
			ready := &Connection{conn: conn}
			ready.ready.Store(true)
			return ready, nil
		}
		lastErr = err
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("amqp: connect: %w", ctx.Err())
		}

		backoff := connectRetryBase * time.Duration(attempt)
		log.Warn("Failed to connect to RabbitMQ, retrying",
			"attempt", attempt,
			"max_retries", maxConnectRetries,
			"backoff_seconds", backoff.Seconds(),
			"error", err)
		if attempt == maxConnectRetries {
			log.Error("Could not connect to RabbitMQ after max retries")
			return nil, fmt.Errorf("amqp: connect: %w", lastErr)
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return nil, fmt.Errorf("amqp: connect: %w", ctx.Err())
		}
	}
	return nil, fmt.Errorf("amqp: connect: %w", lastErr)
}

// dialWithCtx — dial с уважением к отзыву ctx: dial amqp091 сам ctx
// не принимает, поэтому ждём одновременно результат dial'а (ограничен
// dialTimeout) и отмену ctx. При отмене дождёмся завершения dial'а и
// закроем соединение, если оно успело установиться.
func dialWithCtx(ctx context.Context, url string, cfg amqp091.Config) (*amqp091.Connection, error) {
	type result struct {
		conn *amqp091.Connection
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		c, err := amqp091.DialConfig(url, cfg)
		resCh <- result{c, err}
	}()
	select {
	case res := <-resCh:
		return res.conn, res.err
	case <-ctx.Done():
		res := <-resCh
		if res.conn != nil {
			res.conn.Close()
		}
		return nil, ctx.Err()
	}
}

// Ready — флаг готовности: true между успешным подключением и
// закрытием/отключением; !IsClosed закрывает обрыв по инициативе
// брокера, когда Close() ещё не вызван (иначе /readyz кратковременно
// отдаёт 200 на закрытом соединении).
func (c *Connection) Ready() bool {
	return c.ready.Load() && !c.conn.IsClosed()
}

// Channel открывает новый AMQP-канал.
func (c *Connection) Channel() (*amqp091.Channel, error) {
	ch, err := c.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("amqp: open channel: %w", err)
	}
	return ch, nil
}

// NotifyClose регистрирует канал для события закрытия соединения:
// отключение по инициативе брокера, сбой сети или вызов Close.
func (c *Connection) NotifyClose() <-chan *amqp091.Error {
	ch := make(chan *amqp091.Error, 1)
	return c.conn.NotifyClose(ch)
}

// IsClosed — закрыто ли соединение.
func (c *Connection) IsClosed() bool {
	return c.conn.IsClosed()
}

// Close закрывает соединение и сбрасывает флаг готовности.
func (c *Connection) Close() error {
	c.ready.Store(false)
	if err := c.conn.Close(); err != nil && !errors.Is(err, amqp091.ErrClosed) {
		return fmt.Errorf("amqp: close connection: %w", err)
	}
	return nil
}
