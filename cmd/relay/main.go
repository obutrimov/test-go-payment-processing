// Команда relay — outbox-релей и диспетчер вебхуков (спецификация
// §8, §14.1, §14.2). Два параллельных цикла под одним ctx
// (errgroup): outbox-цикл — RelayBatch с публикацией записей outbox в
// брокер (persist), webhook-цикл — доставка просроченных вебхуков с
// ретраями (WebhookDispatcher). Ошибки циклов логируются и не
// останавливают процесс.
//
// Подключение к брокеру: первичное — фатальное после исчерпания
// ретраев (эталон, спецификация §8); последующие обрывы —
// переподключение (outbox-строки не теряются: at-least-once). При
// остановке (SIGINT/SIGTERM) циклы завершают текущую итерацию,
// закрываются каналы издателя и соединение.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"golang.org/x/sync/errgroup"

	"payment-processing/internal/config"
	"payment-processing/internal/health"
	"payment-processing/internal/postgres"
	"payment-processing/internal/repository"
	"payment-processing/internal/service"
)

// defaultHealthPort — порт health-сервера (спецификация §14.1).
const defaultHealthPort = 8082

// app — состояние процесса: зависимости и текущая сессия брокера
// (атомарно заменяется при переподключении; outbox-цикл берёт
// актуальную сессию в каждой итерации).
type app struct {
	cfg        *config.Config
	log        *slog.Logger
	outbox     repository.OutboxRepository
	dispatcher *service.WebhookDispatcher

	broker atomic.Pointer[brokerSession]
}

func main() {
	log := newLogger()
	if err := run(log); err != nil {
		log.Error("Relay terminated with error", "error", err)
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
	cfg, err := config.Load(config.ProfileRelay)
	if err != nil {
		return fmt.Errorf("relay: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg, config.ProfileRelay)
	if err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	defer pool.Close()

	// Операции БД — с таймаутом отдельной операции
	// (DB_OPERATION_TIMEOUT_SECONDS): повесившаяся операция прерывается
	// и цикл ретраит итерацию.
	a := &app{
		cfg:    cfg,
		log:    log,
		outbox: timeoutOutboxRepo{inner: postgres.NewOutboxRepository(pool), timeout: cfg.DBOperationTimeout},
		dispatcher: service.NewWebhookDispatcher(
			timeoutWebhookRepo{inner: postgres.NewWebhookDeliveryRepository(pool, cfg), timeout: cfg.DBOperationTimeout},
			cfg.WebhookDispatchBatchSize,
			cfg.WebhookDispatchConcurrency,
			cfg.WebhookHTTPTimeout,
			log,
		),
	}

	// Health-сервер: /healthz, /readyz (ping БД + флаг AMQP), pprof.
	hs := health.NewServer(cfg.HealthPortOrDefault(defaultHealthPort), pool, a.brokerReady, cfg.PprofEnabled, log)
	go func() {
		if err := hs.Run(ctx); err != nil {
			log.Error("Health server failed", "error", err)
		}
	}()

	// Первичное подключение к брокеру: фатальное после исчерпания
	// ретраев (эталон, спецификация §8).
	if err := a.connectBroker(ctx); err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	go a.superviseBroker(ctx)

	log.Info("Starting outbox relay service")

	// Два цикла под одним ctx: остановка любого (только отзыв ctx —
	// ошибки циклов внутри логируются) останавливает и второй.
	g, runCtx := errgroup.WithContext(ctx)
	g.Go(func() error { return a.runOutboxLoop(runCtx) })
	g.Go(func() error { return a.runWebhookLoop(runCtx) })
	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("relay: %w", err)
	}

	log.Info("Outbox relay service stopping")
	a.closeBroker()
	return nil
}
