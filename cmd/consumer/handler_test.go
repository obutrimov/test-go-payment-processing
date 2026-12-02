package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"

	"payment-processing/internal/amqp"
	"payment-processing/internal/service"
)

// TestExpirationString — per-message TTL: строка целого числа
// миллисекунд без суффикса «ms» (брокер отклоняет «5000ms» с
// PRECONDITION_FAILED, 406, и закрывает канал).
func TestExpirationString(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want string
	}{
		{time.Second, "1000"},
		{5 * time.Second, "5000"},
		{60 * time.Second, "60000"},
		{1500 * time.Millisecond, "1500"},
	}
	for _, tc := range cases {
		got := expirationString(tc.in)
		if got != tc.want {
			t.Errorf("expirationString(%v) = %q, ожидаю %q", tc.in, got, tc.want)
		}
		if strings.ContainsAny(got, "ms") {
			t.Errorf("expirationString(%v) = %q: суффикс «ms» брокер не принимает (406)", tc.in, got)
		}
	}
}

// savedLetter — вызов Save в fake-хранилище.
type savedLetter struct {
	queue   string
	payload []byte
	errText string
}

// deadLetterRepoFake — fake repository.DeadLetterRepository: фиксирует
// вызовы Save; первые `failures` вызовов ошибаются saveErr (имитация
// сбоя БД), остальные — успех.
type deadLetterRepoFake struct {
	mu         sync.Mutex
	saved      []savedLetter
	saveErr    error
	failures   int
	calls      int
	timestamps []time.Time
}

func (f *deadLetterRepoFake) Save(_ context.Context, queue string, payload []byte, errMsg string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.timestamps = append(f.timestamps, time.Now())
	if f.failures > 0 {
		f.failures--
		if f.saveErr != nil {
			return f.saveErr
		}
		return errors.New("db down")
	}
	f.saved = append(f.saved, savedLetter{
		queue:   queue,
		payload: append([]byte(nil), payload...),
		errText: errMsg,
	})
	return nil
}

func (f *deadLetterRepoFake) snapshot() (calls int, timestamps []time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, append([]time.Time(nil), f.timestamps...)
}

func newTestDLQHandler(repo *deadLetterRepoFake) *dlqHandler {
	h := newDLQHandler(repo, slog.New(slog.NewTextHandler(io.Discard, nil)))
	// Тестовый backoff: сохраняем проверку «пауз между попытками»
	// быстрой; продакшен-значения 1с → 60с задаёт newDLQHandler.
	h.retryInitial = 10 * time.Millisecond
	h.retryMax = 40 * time.Millisecond
	return h
}

func TestDLQHandlerValidJSON(t *testing.T) {
	repo := &deadLetterRepoFake{}
	h := newTestDLQHandler(repo)
	body := []byte(`{"payment_id":"44444444-4444-4444-4444-444444444444","attempts":3}`)

	action := h.handle(context.Background(), amqp091.Delivery{Body: body, DeliveryTag: 7})

	if action != amqp.ActionAck {
		t.Fatalf("action = %v, ожидаю ActionAck", action)
	}
	if len(repo.saved) != 1 {
		t.Fatalf("Save вызван %d раз, ожидаю 1", len(repo.saved))
	}
	got := repo.saved[0]
	if got.queue != amqp.QueuePaymentDLQ {
		t.Errorf("queue = %q, ожидаю %q", got.queue, amqp.QueuePaymentDLQ)
	}
	if !bytes.Equal(got.payload, body) {
		t.Errorf("payload = %s, ожидаю исходное тело", got.payload)
	}
	if got.errText != dlqErrorText {
		t.Errorf("error = %q, ожидаю %q", got.errText, dlqErrorText)
	}
}

func TestDLQHandlerInvalidJSON(t *testing.T) {
	repo := &deadLetterRepoFake{}
	h := newTestDLQHandler(repo)
	raw := []byte(`{"payment_id": not-json`)
	wantPayload, err := json.Marshal(string(raw))
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	action := h.handle(context.Background(), amqp091.Delivery{Body: raw, DeliveryTag: 7})

	if action != amqp.ActionAck {
		t.Fatalf("action = %v, ожидаю ActionAck: невалидное сообщение сохраняется, а не теряется", action)
	}
	if len(repo.saved) != 1 {
		t.Fatalf("Save вызван %d раз, ожидаю 1", len(repo.saved))
	}
	got := repo.saved[0]
	if got.queue != amqp.QueuePaymentDLQ {
		t.Errorf("queue = %q, ожидаю %q", got.queue, amqp.QueuePaymentDLQ)
	}
	if !bytes.Equal(got.payload, wantPayload) {
		t.Errorf("payload = %s, ожидаю %s (сырой текст как JSON-строка)", got.payload, wantPayload)
	}
	if got.errText != dlqInvalidPayloadError {
		t.Errorf("error = %q, ожидаю %q", got.errText, dlqInvalidPayloadError)
	}
	// Payload — валидный JSON (JSONB-колонка), декодируется в сырой текст.
	var js string
	if err := json.Unmarshal(got.payload, &js); err != nil {
		t.Fatalf("payload не JSON-строка: %v; payload: %s", err, got.payload)
	}
	if js != string(raw) {
		t.Errorf("декодированный payload = %q, ожидаю %q", js, string(raw))
	}
}

// TestDLQHandlerSaveErrorRetriesWithBackoff — сбой БД: паузы между
// попытками (backoff 10мс → 20мс), без горячего немедленного requeue;
// после успешного сохранения — ActionAck. Проверяется для валидного
// и невалидного тела (оба пути идут через saveDeadLetter).
func TestDLQHandlerSaveErrorRetriesWithBackoff(t *testing.T) {
	cases := map[string][]byte{
		"валидный":   []byte(`{"payment_id":"44444444-4444-4444-4444-444444444444","attempts":3}`),
		"невалидный": []byte(`not-json`),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			repo := &deadLetterRepoFake{failures: 2, saveErr: errors.New("db down")}
			h := newTestDLQHandler(repo)

			action := h.handle(context.Background(), amqp091.Delivery{Body: body, DeliveryTag: 7})

			if action != amqp.ActionAck {
				t.Fatalf("action = %v, ожидаю ActionAck после успешного сохранения", action)
			}
			calls, ts := repo.snapshot()
			if calls != 3 {
				t.Fatalf("Save вызван %d раз, ожидаю 3 (2 сбоя + успех)", calls)
			}
			if len(repo.saved) != 1 {
				t.Fatalf("сохранено писем = %d, ожидаю 1", len(repo.saved))
			}
			// Паузы между попытками: time.After не срабатывает раньше
			// заданного — нижние границы надёжны.
			if gap := ts[1].Sub(ts[0]); gap < 10*time.Millisecond {
				t.Errorf("пауза до 2-й попытки = %s, ожидаю >= 10ms", gap)
			}
			if gap := ts[2].Sub(ts[1]); gap < 20*time.Millisecond {
				t.Errorf("пауза до 3-й попытки = %s, ожидаю >= 20ms (нарастание)", gap)
			}
		})
	}
}

// TestDLQHandlerSaveErrorCtxCancelled — сбой БД + отзыв ctx: повторов
// после отмены нет, ActionRequeue (брокер передоставит, сообщение не
// теряется).
func TestDLQHandlerSaveErrorCtxCancelled(t *testing.T) {
	repo := &deadLetterRepoFake{failures: 100, saveErr: errors.New("db down")}
	h := newTestDLQHandler(repo)
	body := []byte(`{"payment_id":"44444444-4444-4444-4444-444444444444","attempts":3}`)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	action := h.handle(ctx, amqp091.Delivery{Body: body, DeliveryTag: 1})

	if action != amqp.ActionRequeue {
		t.Fatalf("action = %v, ожидаю ActionRequeue при отзыве ctx", action)
	}
	if calls, _ := repo.snapshot(); calls != 1 {
		t.Fatalf("Save вызван %d раз, ожидаю ровно 1 (повторов после отмены нет)", calls)
	}
}

// publishFake — publisher для юнит-тестов: фиксирует вызовы Publish;
// первые `failures` вызовов ошибаются.
type publishFake struct {
	mu          sync.Mutex
	calls       int
	failures    int
	err         error
	bodies      [][]byte
	expirations []string
	timestamps  []time.Time
}

func (p *publishFake) Publish(_ context.Context, _ string, payload []byte, _ bool, expiration string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.timestamps = append(p.timestamps, time.Now())
	p.bodies = append(p.bodies, append([]byte(nil), payload...))
	p.expirations = append(p.expirations, expiration)
	if p.failures > 0 {
		p.failures--
		return p.err
	}
	return nil
}

func (p *publishFake) snapshot() (calls int, bodies [][]byte, expirations []string, ts []time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls,
		append([][]byte(nil), p.bodies...),
		append([]string(nil), p.expirations...),
		append([]time.Time(nil), p.timestamps...)
}

func newTestPaymentHandler(pub publisher) *paymentHandler {
	return &paymentHandler{
		pub:          pub,
		log:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		retryInitial: 10 * time.Millisecond,
		retryMax:     40 * time.Millisecond,
	}
}

var testPaymentID = uuid.MustParse("33333333-3333-3333-3333-333333333333")

// TestReschedulePublishRetriesWithBackoff — сбой публикации в
// payments.new.retry: паузы между попытками (10мс → 20мс), сообщение
// не уезжает в DLQ немедленно; после успеха — ActionAck, body с
// attempts+1 и TTL.
func TestReschedulePublishRetriesWithBackoff(t *testing.T) {
	pub := &publishFake{failures: 2, err: errors.New("broker unavailable")}
	h := newTestPaymentHandler(pub)
	msg := consumerMessage{PaymentID: testPaymentID, Attempts: 0}
	res := &service.HandleResult{Outcome: service.OutcomeRetry, RetryAfter: 5 * time.Second, NextAttempts: 1}

	action := h.reschedule(context.Background(), msg, res)

	if action != amqp.ActionAck {
		t.Fatalf("action = %v, ожидаю ActionAck после успешной публикации", action)
	}
	calls, bodies, expirations, ts := pub.snapshot()
	if calls != 3 {
		t.Fatalf("Publish вызван %d раз, ожидаю 3 (2 сбоя + успех)", calls)
	}
	wantBody := `{"payment_id":"33333333-3333-3333-3333-333333333333","attempts":1}`
	if len(bodies) != 3 || !bytes.Equal(bodies[0], []byte(wantBody)) {
		t.Errorf("bodies = %s, ожидаю 3 публикации с body %s", bodies, wantBody)
	}
	if len(expirations) != 3 || expirations[0] != "5000" {
		t.Errorf("expirations = %v, ожидаю TTL 5000", expirations)
	}
	if gap := ts[1].Sub(ts[0]); gap < 10*time.Millisecond {
		t.Errorf("пауза до 2-й попытки = %s, ожидаю >= 10ms", gap)
	}
	if gap := ts[2].Sub(ts[1]); gap < 20*time.Millisecond {
		t.Errorf("пауза до 3-й попытки = %s, ожидаю >= 20ms (нарастание)", gap)
	}
}

// TestReschedulePublishCtxCancelled — сбой публикации + отзыв ctx:
// повторов после отмены нет, ActionRequeue (сообщение передоставится).
func TestReschedulePublishCtxCancelled(t *testing.T) {
	pub := &publishFake{failures: 100, err: errors.New("broker unavailable")}
	h := newTestPaymentHandler(pub)
	msg := consumerMessage{PaymentID: testPaymentID, Attempts: 0}
	res := &service.HandleResult{Outcome: service.OutcomeRetry, RetryAfter: 5 * time.Second, NextAttempts: 1}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	action := h.reschedule(ctx, msg, res)

	if action != amqp.ActionRequeue {
		t.Fatalf("action = %v, ожидаю ActionRequeue при отзыве ctx", action)
	}
	if calls, _, _, _ := pub.snapshot(); calls != 1 {
		t.Fatalf("Publish вызван %d раз, ожидаю ровно 1 (повторов после отмены нет)", calls)
	}
}

// TestReschedulePublishSuccessFirstTry — публикация с первой попытки:
// один вызов, ActionAck.
func TestReschedulePublishSuccessFirstTry(t *testing.T) {
	pub := &publishFake{}
	h := newTestPaymentHandler(pub)
	msg := consumerMessage{PaymentID: testPaymentID, Attempts: 1}
	res := &service.HandleResult{Outcome: service.OutcomeRetry, RetryAfter: 10 * time.Second, NextAttempts: 2}

	action := h.reschedule(context.Background(), msg, res)

	if action != amqp.ActionAck {
		t.Fatalf("action = %v, ожидаю ActionAck", action)
	}
	calls, _, expirations, _ := pub.snapshot()
	if calls != 1 || expirations[0] != "10000" {
		t.Fatalf("Publish вызван %d раз, expirations = %v, ожидаю 1 вызов с TTL 10000", calls, expirations)
	}
}
