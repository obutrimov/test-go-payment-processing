// Команда webhook-receiver — dev-приёмник вебхуков (спецификация §10):
// POST /webhook — 200 и сохранение записи, POST /webhook/fail — 500
// (эмуляция недоступности получателя для проверки ретраев диспетчера),
// GET /webhooks — последние 100 записей, новые первыми.
//
// Не зависит от БД и брокера; конфигурация — config.Load с профилем
// webhook-receiver: обязательных переменных нет, единственный параметр —
// порт из WEBHOOK_RECEIVER_PORT (дефолт 9000). Хранилище — in-memory
// кольцевой буфер (storage.go). При остановке (SIGINT/SIGTERM) —
// graceful Shutdown с таймаутом.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"payment-processing/internal/config"
)

// Таймауты HTTP-сервера и graceful Shutdown — как у API-процесса.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 60 * time.Second

	shutdownTimeout = 5 * time.Second
)

func main() {
	log := newLogger()
	if err := run(log); err != nil {
		log.Error("Webhook receiver terminated with error", "error", err)
		os.Exit(1)
	}
}

// newLogger — JSON-логгер в stdout, уровень INFO (спецификация §9).
func newLogger() *slog.Logger {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	// Package-level slog репозиториев должен идти в тот же JSON/stdout.
	slog.SetDefault(log)
	return log
}

func run(log *slog.Logger) error {
	cfg, err := config.Load(config.ProfileWebhookReceiver)
	if err != nil {
		return fmt.Errorf("webhook-receiver: %w", err)
	}
	port := cfg.WebhookReceiverPort

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Единый буфер на процесс: все записи (в т.ч. fail-ветки) видны
	// из GET /webhooks.
	store := newStorage()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", receiveWebhook(store, log))
	mux.HandleFunc("POST /webhook/fail", failWebhook(store, log))
	mux.HandleFunc("GET /webhooks", listWebhooks(store))

	return runServer(ctx, port, mux, log)
}

// receiveWebhook — POST /webhook: 200 {"received": true}, запись
// {received_at, headers, body} сохраняется и логируется (эталон §10);
// тело больше maxRequestBodyBytes — 413.
func receiveWebhook(store *storage, log *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !record(w, r, store, log, "webhook received", "/webhook") {
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Received bool `json:"received"`
		}{true})
	}
}

// failWebhook — POST /webhook/fail: та же запись и лог, но ответ 500
// (эмуляция недоступности получателя для проверки ретраев).
func failWebhook(store *storage, log *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !record(w, r, store, log, "webhook received (fail)", "/webhook/fail") {
			return
		}
		writeJSON(w, http.StatusInternalServerError, struct {
			Detail string `json:"detail"`
		}{"Webhook receiver unavailable (emulated)"})
	}
}

// listWebhooks — GET /webhooks: последние записи, новые первыми;
// пустой список сериализуется как [].
func listWebhooks(store *storage) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, store.list())
	}
}

// record читает запрос, сохраняет запись в хранилище и пишет лог
// (path, headers, body — как в эталоне). Чувствительные заголовки
// маскируются и в записи, и в логе; тело больше maxRequestBodyBytes —
// 413 без записи, ok=false (ответ уже написан).
func record(w http.ResponseWriter, r *http.Request, store *storage, log *slog.Logger, msg, path string) bool {
	body, err := readBody(w, r)
	if err != nil {
		log.Warn("Webhook body too large", "path", path, "limit_bytes", maxRequestBodyBytes)
		writeDetail(w, http.StatusRequestEntityTooLarge, "Request body too large")
		return false
	}
	headers := maskSensitiveHeaders(flattenHeaders(r.Header))

	store.append(webhook{
		ReceivedAt: nowUTC(),
		Headers:    headers,
		Body:       body,
	})
	log.Info(msg, "path", path, "headers", headers, "body", body)
	return true
}

// runServer запускает HTTP-сервер на порту port и блокируется до отмены
// ctx; после отмены — graceful Shutdown с таймаутом.
func runServer(ctx context.Context, port int, handler http.Handler, log *slog.Logger) error {
	addr := fmt.Sprintf(":%d", port)

	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("webhook-receiver: listen %s: %w", addr, err)
	}

	log.Info("Webhook receiver starting", "addr", addr)

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Error("Webhook receiver shutdown failed", "error", err)
		}
	}()

	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("webhook-receiver: serve: %w", err)
	}
	log.Info("Webhook receiver stopped")
	return nil
}

// writeJSON сериализует v в JSON с Content-Type application/json.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeDetail — ответ с текстовым detail: {"detail": "..."}; текст 413
// совпадает с API (internal/handler).
func writeDetail(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, struct {
		Detail string `json:"detail"`
	}{detail})
}
