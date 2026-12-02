package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"payment-processing/internal/amqp"
	"payment-processing/internal/backoff"
)

// brokerSession — текущее соединение с брокером и издатель;
// атомарно заменяется при переподключении.
type brokerSession struct {
	conn *amqp.Connection
	pub  *amqp.Publisher
}

// connectBroker — подключение к брокеру (ретраи внутри
// amqp.Connect: до 10 попыток, backoff 5*attempt), объявление
// топологии, создание издателя и сохранение сессии.
func (a *app) connectBroker(ctx context.Context) error {
	conn, err := amqp.Connect(ctx, a.cfg.AMQPURL(), a.log)
	if err != nil {
		return fmt.Errorf("connect to RabbitMQ: %w", err)
	}

	if err := amqp.DeclareTopology(ctx, conn); err != nil {
		conn.Close()
		return fmt.Errorf("declare topology: %w", err)
	}

	pub, err := amqp.NewPublisher(conn, a.cfg.PublishConfirmTimeout)
	if err != nil {
		conn.Close()
		return fmt.Errorf("create publisher: %w", err)
	}

	a.broker.Store(&brokerSession{conn: conn, pub: pub})
	return nil
}

// closeBroker — закрытие текущей сессии: сначала канал издателя,
// затем соединение.
func (a *app) closeBroker() {
	st := a.broker.Swap(nil)
	if st == nil {
		return
	}
	if err := st.pub.Close(); err != nil {
		a.log.Warn("Failed to close publisher channel", "error", err)
	}
	if err := st.conn.Close(); err != nil {
		a.log.Warn("Failed to close AMQP connection", "error", err)
	}
}

// brokerReady — флаг готовности AMQP для /readyz (спецификация §14.1).
func (a *app) brokerReady() bool {
	st := a.broker.Load()
	return st != nil && st.conn.Ready()
}

// superviseBroker — цикл переподключения брокера (спецификация
// §14.1/§14.2): при обрыве соединения создаёт новую сессию
// (amqp.Connect сам ретраит). Webhook-цикл от брокера не зависит;
// outbox-цикл ждёт переподключения — строки не теряются
// (at-least-once). При повторяющихся сбоях переподключения
// (конфликт топологии, права) пауза между сессиями нарастает
// 1с → 30с; сессия, работавшая до обрыва, сбрасывает её.
func (a *app) superviseBroker(ctx context.Context) {
	bk := backoff.New()
	for {
		if st := a.broker.Load(); st != nil {
			closeCh := st.conn.NotifyClose()
			select {
			case <-ctx.Done():
				return
			case <-closeCh:
				if ctx.Err() != nil {
					return
				}
				a.log.Warn("AMQP connection lost, reconnecting")
				// Сессия работала до обрыва — сбрасываем паузу.
				bk.Reset()
			}
		}

		a.closeBroker()
		if err := a.connectBroker(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			// Connect исчерпал собственные ретраи и залогировал
			// их; продолжаем попытки с нарастающей паузой —
			// строки outbox ждут.
			bk.Grow()
			if werr := bk.Wait(ctx); werr != nil {
				return
			}
		}
	}
}

// runOutboxLoop — outbox-цикл (эталон, спецификация §8): каждые
// OUTBOX_POLL_INTERVAL_SECONDS — RelayBatch(OUTBOX_BATCH_SIZE) с
// публикацией в брокер. Полностью релейнутый батч (удалено строк ==
// OUTBOX_BATCH_SIZE) — признак, что в outbox, вероятно, есть ещё строки:
// повторный опрос сразу, без ожидания тика. Ошибка итерации логируется,
// цикл живёт.
func (a *app) runOutboxLoop(ctx context.Context) error {
	ticker := time.NewTicker(a.cfg.OutboxPollInterval)
	defer ticker.Stop()

	for {
		removed, err := a.pollOutboxOnce(ctx)
		if err != nil {
			if ctx.Err() == nil {
				a.log.Error("An error occurred during the outbox polling", "error", err)
			}
		}
		if removed == a.cfg.OutboxBatchSize {
			select {
			case <-ctx.Done():
				return nil
			default:
			}
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// pollOutboxOnce — одна итерация релея: RelayBatch с publish-
// колбэком, публикующим payload в очередь topic из строки outbox
// (persist, без TTL — спецификация §8). Ошибки публикации в ошибку
// итерации не входят — их логирует репозиторий, строка остаётся в
// outbox. Возвращает число удалённых строк.
func (a *app) pollOutboxOnce(ctx context.Context) (int, error) {
	st := a.broker.Load()
	if st == nil {
		return 0, errors.New("outbox polling: broker connection is not established")
	}
	removed, err := a.outbox.RelayBatch(ctx, a.cfg.OutboxBatchSize,
		func(ctx context.Context, topic string, payload []byte) error {
			return st.pub.Publish(ctx, topic, payload, true, "")
		})
	return removed, err
}
