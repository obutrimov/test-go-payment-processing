// Команда consumer — подписчик очереди payments.new (спецификация
// §6, §14.1, §14.2). Обработка платежа — service.ProcessingService
// (эмуляция платёжного шлюза вне транзакций БД и атомарное
// завершение CompleteIfPending), ретраи — републикация в
// payments.new.retry с per-message TTL, исчерпанные ретраи и
// не-транзиентные ошибки — в payments.new.dlq через DLX, где
// DLQ-хендлер сохраняет сообщения в dead_letters.
//
// При потере соединения цикл «Connect → DeclareTopology → consume →
// закрыть каналы и соединение» повторяется (ретраи — внутри
// amqp.Connect). При остановке (SIGINT/SIGTERM) новый поток
// доставок прекращается, in-flight сообщения доводят до подтверждения
// (дрейн воркеров), затем закрываются каналы и соединение.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"
	"golang.org/x/sync/errgroup"

	"payment-processing/internal/amqp"
	"payment-processing/internal/backoff"
	"payment-processing/internal/config"
	"payment-processing/internal/health"
	"payment-processing/internal/postgres"
	"payment-processing/internal/repository"
	"payment-processing/internal/service"
)

const (
	// defaultHealthPort — порт health-сервера (спецификация §14.1).
	defaultHealthPort = 8081

	// Имена подписчиков — для наблюдаемости в RabbitMQ.
	consumerNewName = "consumer-payments-new"
	consumerDLQName = "consumer-payments-dlq"

	// minSessionDuration — сессия, жившая не меньше этого времени,
	// считается успешной (работала до сбоя): пауза между сессиями
	// после неё сбрасывается, а не нарастает.
	minSessionDuration = time.Minute
)

// sessionQueues — очереди, которые consumer потребляет за сессию.
// Продакшн использует productionQueues; тесты подставляют собственные
// очереди, чтобы не конкурировать с запущенными сервисами на брокере.
type sessionQueues struct {
	newQueue string
	dlqQueue string
}

var productionQueues = sessionQueues{
	newQueue: amqp.QueuePaymentNew,
	dlqQueue: amqp.QueuePaymentDLQ,
}

// app — состояние процесса: зависимости и текущая сессия брокера
// (атомарно заменяется при переподключении; читается health-сервером).
type app struct {
	cfg *config.Config
	log *slog.Logger

	svc *service.ProcessingService
	dlq repository.DeadLetterRepository

	conn atomic.Pointer[amqp.Connection]
}

func main() {
	log := newLogger()
	if err := run(log); err != nil {
		log.Error("Consumer terminated with error", "error", err)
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
	cfg, err := config.Load(config.ProfileConsumer)
	if err != nil {
		return fmt.Errorf("consumer: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.NewPool(ctx, cfg, config.ProfileConsumer)
	if err != nil {
		return fmt.Errorf("consumer: %w", err)
	}
	defer pool.Close()

	// Операции БД — с таймаутом отдельной операции
	// (DB_OPERATION_TIMEOUT_SECONDS): повесившаяся операция прерывается
	// и ретраится как транзиентная.
	a := &app{
		cfg: cfg,
		log: log,
		svc: service.NewProcessingService(
			timeoutPaymentRepo{inner: postgres.NewPaymentRepository(pool), timeout: cfg.DBOperationTimeout},
			cfg.ProcessingMaxRetries,
			cfg.ProcessingRetryInitial,
			cfg.ProcessingRetryMax,
			log,
		),
		dlq: timeoutDeadLetterRepo{inner: postgres.NewDeadLetterRepository(pool), timeout: cfg.DBOperationTimeout},
	}

	// Health-сервер: /healthz, /readyz (ping БД + флаг AMQP), pprof.
	hs := health.NewServer(cfg.HealthPortOrDefault(defaultHealthPort), pool, a.ready, cfg.PprofEnabled, log)
	go func() {
		if err := hs.Run(ctx); err != nil {
			log.Error("Health server failed", "error", err)
		}
	}()

	log.Info("Consumer service starting")

	// Цикл сессий: ошибка сессии (потеря соединения, сбой подписки,
	// конфликт топологии) — переподключение через Connect с нарастающей
	// паузой 1с → 30с; отзыв ctx — остановка. Сессия, жившая не меньше
	// minSessionDuration, считается успешной: после неё пауза сбрасывается.
	bk := backoff.New()
	for {
		if ctx.Err() != nil {
			break
		}
		start := time.Now()
		if err := a.runCycle(ctx); err != nil && ctx.Err() == nil {
			log.Error("Consumer session ended, reconnecting", "error", err)
			if time.Since(start) >= minSessionDuration {
				bk.Reset()
			} else {
				bk.Grow()
			}
			if werr := bk.Wait(ctx); werr != nil {
				break
			}
		}
		if ctx.Err() != nil {
			break
		}
	}

	log.Info("Consumer service stopped")
	return nil
}

// ready — флаг готовности для /readyz: текущая сессия и её флаг
// готовности (спецификация §14.1).
func (a *app) ready() bool {
	c := a.conn.Load()
	return c != nil && c.Ready()
}

// runCycle — одна сессия брокера над продакшен-очередями.
func (a *app) runCycle(ctx context.Context) error {
	return a.runCycleOn(ctx, productionQueues)
}

// runCycleOn — одна сессия брокера над очередями q: подключение,
// объявление топологии, параллельное потребление q.newQueue и
// q.dlqQueue; на выходе — закрытие каналов и соединения
// (defer, LIFO: каналы раньше соединения).
//
// Контексты разделены (спецификация §14.2): feedCtx — ctx errgroup,
// прекращает приём новых доставок (сигнал или отказ любой подписки);
// workCtx — от context.Background(), отменяется только при потере
// соединения или по истечении SHUTDOWN_DRAIN_TIMEOUT_SECONDS: при
// штатной остановке in-flight сообщения доводят обработку до
// подтверждения (дрейн), а не сбрасывают.
func (a *app) runCycleOn(ctx context.Context, q sessionQueues) error {
	conn, err := amqp.Connect(ctx, a.cfg.AMQPURL(), a.log)
	if err != nil {
		a.conn.Store(nil)
		return fmt.Errorf("consumer: %w", err)
	}
	a.conn.Store(conn)
	defer a.conn.Store(nil)
	defer a.closeConn(conn)

	if err := amqp.DeclareTopology(ctx, conn); err != nil {
		return fmt.Errorf("consumer: declare topology: %w", err)
	}

	publisher, err := amqp.NewPublisher(conn, a.cfg.PublishConfirmTimeout)
	if err != nil {
		return fmt.Errorf("consumer: create publisher: %w", err)
	}
	defer publisher.Close()

	newConsumer, err := amqp.NewConsumer(conn, a.log)
	if err != nil {
		return fmt.Errorf("consumer: open consumer channel: %w", err)
	}
	defer newConsumer.Close()

	dlqConsumer, err := amqp.NewConsumer(conn, a.log)
	if err != nil {
		return fmt.Errorf("consumer: open DLQ consumer channel: %w", err)
	}
	defer dlqConsumer.Close()

	// workCtx живёт дольше сигнального ctx: при штатной остановке
	// in-flight сообщения завершают обработку и подтверждаются (дрейн,
	// спецификация §14.2); отменяется только при потере соединения или
	// по истечении SHUTDOWN_DRAIN_TIMEOUT_SECONDS.
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	payments := newPaymentHandler(a.svc, publisher, a.log)
	dlq := newDLQHandler(a.dlq, a.log)

	// feedCtx = runCtx errgroup: отказ одной подписки отменяет вторую
	// и завершает сессию (переподключение в цикле run).
	g, feedCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := newConsumer.Consume(feedCtx, q.newQueue, consumerNewName,
			a.cfg.ConsumerPrefetch, a.cfg.ConsumerConcurrency,
			func(_ context.Context, d amqp091.Delivery) amqp.DeliveryAction {
				return payments.handle(workCtx, d)
			}); err != nil {
			return fmt.Errorf("consumer: consume %s: %w", q.newQueue, err)
		}
		return nil
	})
	g.Go(func() error {
		if err := dlqConsumer.Consume(feedCtx, q.dlqQueue, consumerDLQName,
			a.cfg.ConsumerPrefetch, a.cfg.ConsumerConcurrency,
			func(_ context.Context, d amqp091.Delivery) amqp.DeliveryAction {
				return dlq.handle(workCtx, d)
			}); err != nil {
			return fmt.Errorf("consumer: consume %s: %w", q.dlqQueue, err)
		}
		return nil
	})

	errCh := make(chan error, 1)
	go func() { errCh <- g.Wait() }()

	// Дренаж in-flight: отзыв feedCtx (сигнал) останавливает приём
	// новых доставок, in-flight сообщения получают на завершение
	// SHUTDOWN_DRAIN_TIMEOUT_SECONDS; по таймауту workCtx отменяется
	// (обработка прерывается, сообщения requeue'ятся — не теряются).
	// Потеря соединения — немедленная отмена workCtx.
	closeCh := conn.NotifyClose()
	select {
	case <-closeCh:
		if feedCtx.Err() == nil {
			a.log.Warn("AMQP connection closed, reconnecting")
		}
		cancelWork()
		return <-errCh
	case <-feedCtx.Done():
		drainTimer := time.NewTimer(a.cfg.ShutdownDrainTimeout)
		var err error
		select {
		case err = <-errCh:
			// In-flight довелись раньше таймаута — дренаж окончен.
			drainTimer.Stop()
		case <-drainTimer.C:
			cancelWork()
			err = <-errCh
		}
		return err
	}
}

// closeConn — закрытие соединения; ошибка не фатальна (соединение
// может быть уже закрыто брокером).
func (a *app) closeConn(conn *amqp.Connection) {
	if err := conn.Close(); err != nil {
		a.log.Warn("Failed to close AMQP connection", "error", err)
	}
}
