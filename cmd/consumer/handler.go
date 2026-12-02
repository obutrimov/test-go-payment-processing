package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"

	"payment-processing/internal/amqp"
	"payment-processing/internal/repository"
	"payment-processing/internal/service"
)

// consumerMessage — сообщение очередей payments.new /
// payments.new.retry / payments.new.dlq (спецификация §5).
type consumerMessage struct {
	PaymentID uuid.UUID `json:"payment_id"`
	Attempts  int       `json:"attempts"`
}

// publisher — интерфейс публикации (реализует *amqp.Publisher);
// шов для тестов.
type publisher interface {
	Publish(ctx context.Context, queue string, payload []byte, persistent bool, expiration string) error
}

// paymentHandler — обработчик сообщений payments.new: обработка через
// ProcessingService, по её исходу — ack, републикация в
// payments.new.retry (attempts+1, per-message TTL) или nack без
// requeue (через DLX в DLQ).
type paymentHandler struct {
	svc *service.ProcessingService
	pub publisher
	log *slog.Logger

	// retryInitial/retryMax — backoff повторных попыток публикации
	// retry-сообщения при сбое (1с → 60с); тесты сокращают.
	retryInitial time.Duration
	retryMax     time.Duration
}

// newPaymentHandler — обработчик payments.new с backoff публикации
// retry-сообщения 1с → 60с.
func newPaymentHandler(svc *service.ProcessingService, pub publisher, log *slog.Logger) *paymentHandler {
	return &paymentHandler{
		svc:          svc,
		pub:          pub,
		log:          log,
		retryInitial: time.Second,
		retryMax:     60 * time.Second,
	}
}

// handle — одна доставка. workCtx живёт при дренаже в остановку и
// отменяется при потере соединения (см. runCycle).
func (h *paymentHandler) handle(workCtx context.Context, d amqp091.Delivery) amqp.DeliveryAction {
	var msg consumerMessage
	if err := json.Unmarshal(d.Body, &msg); err != nil {
		// Нераспакованное сообщение обработать нельзя: nack без
		// requeue, в DLQ.
		h.log.Error("Failed to parse payment message, moving to DLQ",
			"delivery_tag", d.DeliveryTag, "error", err)
		return amqp.ActionNack
	}

	res, err := h.svc.Handle(workCtx, msg.PaymentID, msg.Attempts)
	if err != nil {
		// Отзыв ctx (остановка или потеря соединения): requeue —
		// брокер передоставит сообщение.
		return amqp.ActionRequeue
	}

	switch res.Outcome {
	case service.OutcomeRetry:
		return h.reschedule(workCtx, msg, res)
	case service.OutcomeDLQ:
		// Ретраи исчерпаны или не-транзиентная ошибка: nack без
		// requeue, сообщение уходит в DLQ через DLX.
		return amqp.ActionNack
	default: // service.OutcomeAck
		return amqp.ActionAck
	}
}

// reschedule — републикация сообщения в payments.new.retry с
// attempts+1 и TTL (expiration) — по истечении TTL RabbitMQ возвращает
// его в payments.new через DLX (спецификация §5). Исходное сообщение
// ack'ится только после успешной публикации. Сбой публикации —
// повторные попытки с backoff 1с → 60с (ctx-aware): сообщение не
// теряется и не гоняется в DLQ; при отзыве workCtx — requeue (брокер
// передоставит).
func (h *paymentHandler) reschedule(workCtx context.Context, msg consumerMessage, res *service.HandleResult) amqp.DeliveryAction {
	body, err := json.Marshal(consumerMessage{PaymentID: msg.PaymentID, Attempts: res.NextAttempts})
	if err != nil {
		h.log.Error("Failed to marshal retry message, moving to DLQ",
			"payment_id", msg.PaymentID, "error", err)
		return amqp.ActionNack
	}
	publish := func(ctx context.Context) error {
		return h.pub.Publish(ctx, amqp.QueuePaymentRetry, body, true, expirationString(res.RetryAfter))
	}
	if err := publish(workCtx); err == nil {
		return amqp.ActionAck
	} else if workCtx.Err() != nil {
		// Отзыв ctx (остановка или потеря соединения): requeue —
		// брокер передоставит сообщение.
		return amqp.ActionRequeue
	} else {
		h.log.Error("Failed to publish retry message, retrying",
			"payment_id", msg.PaymentID, "attempts", res.NextAttempts, "error", err)
	}
	delay := h.retryInitial
	for {
		select {
		case <-time.After(delay):
		case <-workCtx.Done():
			return amqp.ActionRequeue
		}
		err = publish(workCtx)
		if err == nil {
			return amqp.ActionAck
		}
		if workCtx.Err() != nil {
			return amqp.ActionRequeue
		}
		h.log.Error("Failed to publish retry message, retrying",
			"payment_id", msg.PaymentID, "attempts", res.NextAttempts, "error", err)
		delay *= 2
		if delay > h.retryMax {
			delay = h.retryMax
		}
	}
}

// expirationString — per-message TTL: строка целого числа
// миллисекунд ("5000"). Суффикс «ms» брокер не принимает:
// PRECONDITION_FAILED (406) и закрытие канала.
func expirationString(d time.Duration) string {
	return fmt.Sprintf("%d", d.Milliseconds())
}

// dlqErrorText — текст ошибки в dead_letters для сообщений,
// попавших в DLQ (эталон, спецификация §6).
const dlqErrorText = "Payment processing failed: retries exhausted"

// dlqInvalidPayloadError — текст ошибки в dead_letters для сообщений
// DLQ, не являющихся валидным JSON.
const dlqInvalidPayloadError = "invalid DLQ message payload"

// dlqHandler — обработчик сообщений payments.new.dlq: сохранение в
// dead_letters (спецификация §6). Невалидный JSON тоже сохраняется
// (сырой текст как JSON-строка): у DLQ очереди нет DLX, терять
// сообщение нельзя. Сбой сохранения — повторные попытки с backoff
// 1с → 60с (ctx-aware), без горячего цикла немедленных requeue; при
// отзыве workCtx — requeue (брокер передоставит, сообщение не
// теряется).
type dlqHandler struct {
	repo repository.DeadLetterRepository
	log  *slog.Logger

	// retryInitial/retryMax — backoff повторных попыток сохранения
	// при сбое БД (1с → 60с); тесты сокращают.
	retryInitial time.Duration
	retryMax     time.Duration
}

// newDLQHandler — DLQ-хендлер с backoff сохранения 1с → 60с.
func newDLQHandler(repo repository.DeadLetterRepository, log *slog.Logger) *dlqHandler {
	return &dlqHandler{
		repo:         repo,
		log:          log,
		retryInitial: time.Second,
		retryMax:     60 * time.Second,
	}
}

// saveDeadLetter — сохранение письма с ретраями при сбое БД
// (backoff 1с → 60с, ctx-aware): успех — ActionAck, отзыв workCtx —
// ActionRequeue. logAttrs — атрибуты логов (payment_id/attempts или
// delivery_tag).
func (h *dlqHandler) saveDeadLetter(workCtx context.Context, queue string, payload []byte, errMsg string, logAttrs ...any) amqp.DeliveryAction {
	err := h.repo.Save(workCtx, queue, payload, errMsg)
	if err == nil {
		return amqp.ActionAck
	}
	h.log.Error("Failed to save dead letter, retrying", append(logAttrs, "error", err)...)
	delay := h.retryInitial
	for {
		select {
		case <-time.After(delay):
		case <-workCtx.Done():
			h.log.Error("Dead letter save aborted, requeueing", append(logAttrs, "error", workCtx.Err())...)
			return amqp.ActionRequeue
		}
		err = h.repo.Save(workCtx, queue, payload, errMsg)
		if err == nil {
			return amqp.ActionAck
		}
		h.log.Error("Failed to save dead letter, retrying", append(logAttrs, "error", err)...)
		delay *= 2
		if delay > h.retryMax {
			delay = h.retryMax
		}
	}
}

func (h *dlqHandler) handle(workCtx context.Context, d amqp091.Delivery) amqp.DeliveryAction {
	var msg consumerMessage
	if err := json.Unmarshal(d.Body, &msg); err != nil {
		// payment_id извлечь нельзя, но и терять нельзя: сырой текст
		// сохраняется в JSONB-колонку как JSON-строка.
		h.log.Error("DLQ message is not valid JSON, saving raw payload to dead letters",
			"delivery_tag", d.DeliveryTag, "error", err)
		payload, merr := json.Marshal(string(d.Body))
		if merr != nil {
			// json.Marshal(string) на практике не ошибается; если
			// ошибся — сохранять нечего, nack без requeue.
			h.log.Error("Failed to marshal raw DLQ message, dropping",
				"delivery_tag", d.DeliveryTag, "error", merr)
			return amqp.ActionNack
		}
		return h.saveDeadLetter(workCtx, amqp.QueuePaymentDLQ, payload, dlqInvalidPayloadError,
			"delivery_tag", d.DeliveryTag)
	}

	h.log.Error("Message received from DLQ, saving to dead letters",
		"payment_id", msg.PaymentID, "attempts", msg.Attempts)
	return h.saveDeadLetter(workCtx, amqp.QueuePaymentDLQ, d.Body, dlqErrorText,
		"payment_id", msg.PaymentID, "attempts", msg.Attempts)
}
