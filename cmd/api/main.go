// Команда api — REST-сервис процессинга платежей (спецификация §1, §4,
// §14.1). При старте последовательно: конфигурация из окружения → пул pgx
// (с проверкой доступности БД) → миграции → роутер (батч 5) → HTTP-сервер.
// Остановка (SIGINT/SIGTERM): graceful Shutdown HTTP-сервера с таймаутом,
// затем закрытие пула; миграции применяются при каждом старте (идемпотентно,
// драйвер pgx с advisory-локом, параллельные старты безопасны).
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"payment-processing/internal/config"
	"payment-processing/internal/handler"
	"payment-processing/internal/postgres"
	"payment-processing/internal/service"
)

func main() {
	log := newLogger()
	if err := run(log); err != nil {
		log.Error("API terminated with error", "error", err)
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
	cfg, err := config.Load(config.ProfileAPI)
	if err != nil {
		return fmt.Errorf("api: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg, config.ProfileAPI)
	if err != nil {
		return fmt.Errorf("api: %w", err)
	}
	defer pool.Close()

	if err := postgres.Migrate(ctx, cfg); err != nil {
		return fmt.Errorf("api: migrate: %w", err)
	}

	payments := service.NewPaymentService(postgres.NewPaymentRepository(pool))
	router := handler.NewRouter(cfg.APIKey, payments, pool, log)

	return runServer(ctx, cfg.APIPort, router, log)
}
