package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"

	"payment-processing/internal/amqp"
	"payment-processing/internal/config"
	"payment-processing/internal/domain"
	"payment-processing/internal/postgres"
	"payment-processing/internal/repository"
	"payment-processing/internal/service"
)

// requireIntegration — пропуск теста, если флаг RUN_INTEGRATION_TESTS
// не задан: гейт обязан проходить без PostgreSQL и RabbitMQ.
func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("RUN_INTEGRATION_TESTS") != "1" {
		t.Skip("интеграционный тест: задайте RUN_INTEGRATION_TESTS=1 для запуска")
	}
}

// testAMQPURL — из TEST_AMQP_URL; дефолт — rabbitmq из docker-compose
// (user/password@rabbitmq:5672).
func testAMQPURL() string {
	if u := os.Getenv("TEST_AMQP_URL"); u != "" {
		return u
	}
	return "amqp://user:password@rabbitmq:5672"
}

// testDatabaseURL — DSN из TEST_DATABASE_URL; дефолт — postgres из
// docker-compose (user/password/payments@postgres:5432).
func testDatabaseURL() string {
	if dsn := os.Getenv("TEST_DATABASE_URL"); dsn != "" {
		return dsn
	}
	return "postgres://user:password@postgres:5432/payments"
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// testPostgresConfig — config для тестовой БД из testDatabaseURL.
func testPostgresConfig(t *testing.T) *config.Config {
	t.Helper()
	u, err := url.Parse(testDatabaseURL())
	if err != nil {
		t.Fatalf("разбор DSN %q: %v", testDatabaseURL(), err)
	}
	if u.User == nil {
		t.Fatalf("DSN %q: не указан пользователь", testDatabaseURL())
	}
	pass, _ := u.User.Password()
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("разбор порта DSN %q: %v", testDatabaseURL(), err)
	}
	return &config.Config{
		PostgresUser:     u.User.Username(),
		PostgresPassword: pass,
		PostgresHost:     u.Hostname(),
		PostgresPort:     port,
		PostgresDB:       u.Path[1:],
	}
}

// testConsumerConfig — config consumer'а для интеграционных тестов:
// брокер из testAMQPURL, остальные значения — дефолты спецификации.
func testConsumerConfig(t *testing.T) *config.Config {
	t.Helper()
	u, err := url.Parse(testAMQPURL())
	if err != nil {
		t.Fatalf("разбор AMQP URL %q: %v", testAMQPURL(), err)
	}
	if u.User == nil {
		t.Fatalf("AMQP URL %q: не указан пользователь", testAMQPURL())
	}
	pass, _ := u.User.Password()
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("разбор порта AMQP URL %q: %v", testAMQPURL(), err)
	}
	return &config.Config{
		RabbitMQUser:          u.User.Username(),
		RabbitMQPassword:      pass,
		RabbitMQHost:          u.Hostname(),
		RabbitMQPort:          port,
		ConsumerPrefetch:      10,
		ConsumerConcurrency:   5,
		PublishConfirmTimeout: 10 * time.Second,
		DBOperationTimeout:    30 * time.Second,
		ShutdownDrainTimeout:  15 * time.Second,
	}
}

// waitForQueue — опрос состояния очереди (пассивное объявление) до
// выполнения cond или дедлайна.
func waitForQueue(t *testing.T, ch *amqp091.Channel, name string, cond func(amqp091.Queue) bool, timeout time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		q, err := ch.QueueDeclarePassive(name, false, false, false, false, nil)
		if err != nil {
			t.Fatalf("пассивное объявление %s: %v", name, err)
		}
		if cond(q) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("не дождалось состояния очереди %s: %s", name, what)
}

// connectTestBroker — соединение с тестовым брокером и объявленная
// топология (закрытие соединения — cleanup).
func connectTestBroker(t *testing.T, cfg *config.Config) *amqp.Connection {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := amqp.Connect(ctx, cfg.AMQPURL(), discardLogger())
	if err != nil {
		t.Fatalf("подключение к RabbitMQ: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := amqp.DeclareTopology(ctx, conn); err != nil {
		t.Fatalf("объявление топологии: %v", err)
	}
	return conn
}

// drainTestSetup — инфраструктура дренажных тестов: PostgreSQL со
// схемой и PENDING-платежом, app с детерминированной эмуляцией
// шлюза (задержка gatewayDelay, успех), опубликованное сообщение в
// тестовую очередь и канал наблюдения за очередями. Тестовые очереди
// (payments.new.test.* / payments.new.dlq.test.*) объявляются на
// наблюдательном соединении до публикации: drain-тесты не видят
// сообщений из общих очередей и не конкурируют с запущенными
// сервисами на том же брокере.
func drainTestSetup(t *testing.T, ctx context.Context, gatewayDelay time.Duration) (*app, uuid.UUID, repository.PaymentRepository, sessionQueues, *amqp091.Channel) {
	t.Helper()
	pgCfg := testPostgresConfig(t)
	ctxM, cancelM := context.WithTimeout(ctx, 30*time.Second)
	defer cancelM()
	if err := postgres.Migrate(ctxM, pgCfg); err != nil {
		t.Fatalf("применение миграций: %v", err)
	}
	pool, err := postgres.NewPool(ctxM, pgCfg, config.ProfileConsumer)
	if err != nil {
		t.Fatalf("создание пула: %v", err)
	}
	t.Cleanup(pool.Close)
	repo := postgres.NewPaymentRepository(pool)

	// Уникальные тестовые очереди: drain-тесты не видят чужих
	// подписчиков на общих очередях (запущенные сервисы).
	suffix := uuid.NewString()[:8]
	q := sessionQueues{
		newQueue: "payments.new.test." + suffix,
		dlqQueue: "payments.new.dlq.test." + suffix,
	}

	paymentID := uuid.New()
	payment := &domain.Payment{
		ID:             paymentID,
		Amount:         "10.00",
		Currency:       domain.CurrencyRUB,
		Status:         domain.PaymentStatusPending,
		IdempotencyKey: "it-drain-" + uuid.NewString(),
		WebhookURL:     "http://127.0.0.1:9999/callback",
	}
	if err := repo.CreateWithOutbox(ctx, payment, &domain.Outbox{
		ID:      uuid.New(),
		Topic:   q.newQueue,
		Payload: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("создание платежа: %v", err)
	}

	a := &app{
		cfg: testConsumerConfig(t),
		log: discardLogger(),
		svc: service.NewProcessingService(
			timeoutPaymentRepo{inner: repo, timeout: 30 * time.Second},
			3, 5*time.Second, 60*time.Second, discardLogger(),
		),
		dlq: timeoutDeadLetterRepo{inner: postgres.NewDeadLetterRepository(pool), timeout: 30 * time.Second},
	}
	a.svc.GatewayDelay = func() time.Duration { return gatewayDelay }
	a.svc.GatewaySucceeds = func() bool { return true }

	// Наблюдение за очередями — отдельное соединение (соединение
	// сессии runCycle закроет само). Тестовые очереди объявляются на
	// нём до публикации.
	observerConn := connectTestBroker(t, a.cfg)
	obsCh, err := observerConn.Channel()
	if err != nil {
		t.Fatalf("открытие канала наблюдения: %v", err)
	}
	t.Cleanup(func() { _ = obsCh.Close() })
	if _, err := obsCh.QueueDeclare(q.newQueue, true, false, false, false,
		amqp091.Table{"x-dead-letter-exchange": "", "x-dead-letter-routing-key": q.dlqQueue}); err != nil {
		t.Fatalf("объявление тестовой очереди %s: %v", q.newQueue, err)
	}
	if _, err := obsCh.QueueDeclare(q.dlqQueue, true, false, false, false, nil); err != nil {
		t.Fatalf("объявление тестовой очереди %s: %v", q.dlqQueue, err)
	}
	// Удаление тестовых очередей регистрируется позже закрытия obsCh:
	// cleanup выполняется в обратном порядке, поэтому очереди удаляются,
	// пока канал наблюдения ещё открыт.
	t.Cleanup(func() {
		_, _ = obsCh.QueueDelete(q.newQueue, false, false, false)
		_, _ = obsCh.QueueDelete(q.dlqQueue, false, false, false)
	})

	publisherConn := connectTestBroker(t, a.cfg)
	pub, err := amqp.NewPublisher(publisherConn, a.cfg.PublishConfirmTimeout)
	if err != nil {
		t.Fatalf("создание издателя: %v", err)
	}
	body, err := json.Marshal(consumerMessage{PaymentID: paymentID, Attempts: 0})
	if err != nil {
		t.Fatalf("сериализация сообщения: %v", err)
	}
	if err := pub.Publish(ctx, q.newQueue, body, true, ""); err != nil {
		t.Fatalf("публикация сообщения: %v", err)
	}
	_ = pub.Close()

	return a, paymentID, repo, q, obsCh
}

// TestRunCycleDrainInFlightOnShutdown — отмена сигнального ctx при
// in-flight сообщении: обработка доводится до завершения, сообщение
// ack-нуется (дрейн, спецификация §14.2), сессия завершается без
// ошибки, сообщение не requeue'ится и не уходит в DLQ.
func TestRunCycleDrainInFlightOnShutdown(t *testing.T) {
	requireIntegration(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a, paymentID, repo, q, obsCh := drainTestSetup(t, ctx, 3*time.Second)

	// Сессия: старт, ожидание in-flight, отмена сигнального ctx.
	cycleCtx, cancelCycle := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- a.runCycleOn(cycleCtx, q) }()

	// In-flight: сообщение снято с очереди (unacked) — воркер держит
	// его на 3-секундной эмуляции шлюза.
	waitForQueue(t, obsCh, q.newQueue,
		func(queue amqp091.Queue) bool { return queue.Messages == 0 && queue.Consumers > 0 },
		10*time.Second, "сообщение не взято в работу (in-flight)")

	start := time.Now()
	cancelCycle()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runCycle: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("runCycle не завершился после отмены сигнального ctx: дренаж завис")
	}
	// Дренаж завершился доводкой in-flight, а не ожиданием полного
	// SHUTDOWN_DRAIN_TIMEOUT_SECONDS (эмуляция шлюза 3с).
	if elapsed := time.Since(start); elapsed > 15*time.Second {
		t.Errorf("дренаж занял %s, ожидаю меньше SHUTDOWN_DRAIN_TIMEOUT_SECONDS (15с)", elapsed)
	}

	// Платёж завершён: in-flight доведён до конца.
	updated, err := repo.GetByID(ctx, paymentID)
	if err != nil {
		t.Fatalf("чтение платежа: %v", err)
	}
	if updated.Status != domain.PaymentStatusSucceeded {
		t.Errorf("статус платежа = %s, ожидаю SUCCEEDED (in-flight доведён до завершения)", updated.Status)
	}

	// Сообщение подтверждено (ack): очередь пуста, в DLQ не ушло,
	// не requeue'ится.
	newQ, err := obsCh.QueueDeclarePassive(q.newQueue, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("пассивное объявление %s: %v", q.newQueue, err)
	}
	if newQ.Messages != 0 {
		t.Errorf("%s содержит %d сообщений, ожидаю 0 (сообщение не должно requeue'иться)", q.newQueue, newQ.Messages)
	}
	dlqQ, err := obsCh.QueueDeclarePassive(q.dlqQueue, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("пассивное объявление %s: %v", q.dlqQueue, err)
	}
	if dlqQ.Messages != 0 {
		t.Errorf("%s содержит %d сообщений, ожидаю 0", q.dlqQueue, dlqQ.Messages)
	}
}

// TestRunCycleDrainTimeoutRequeues — in-flight, не завершившееся за
// SHUTDOWN_DRAIN_TIMEOUT_SECONDS: workCtx отменяется по таймауту,
// обработка прерывается, сообщение requeue'ится (не теряется),
// сессия завершается до доведения обработки.
func TestRunCycleDrainTimeoutRequeues(t *testing.T) {
	requireIntegration(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Эмуляция шлюза 3с дольше дренажного таймаута 500мс — in-flight
	// гарантированно не укладывается.
	a, paymentID, repo, q, obsCh := drainTestSetup(t, ctx, 3*time.Second)
	a.cfg.ShutdownDrainTimeout = 500 * time.Millisecond

	cycleCtx, cancelCycle := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() { errCh <- a.runCycleOn(cycleCtx, q) }()

	waitForQueue(t, obsCh, q.newQueue,
		func(queue amqp091.Queue) bool { return queue.Messages == 0 && queue.Consumers > 0 },
		10*time.Second, "сообщение не взято в работу (in-flight)")

	start := time.Now()
	cancelCycle()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runCycle: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runCycle не завершился по дренажному таймауту")
	}
	// Сессия завершилась по таймауту (500мс), а не доведением
	// обработки (3с).
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("дренаж занял %s, ожидаю ~SHUTDOWN_DRAIN_TIMEOUT_SECONDS (500мс), а не время обработки (3с)", elapsed)
	}

	// Платёж не завершён: обработка прервана.
	updated, err := repo.GetByID(ctx, paymentID)
	if err != nil {
		t.Fatalf("чтение платежа: %v", err)
	}
	if updated.Status != domain.PaymentStatusPending {
		t.Errorf("статус платежа = %s, ожидаю PENDING (обработка прервана по таймауту)", updated.Status)
	}

	// Сообщение не потеряно: requeue в тестовую очередь, в DLQ не ушло.
	newQ, err := obsCh.QueueDeclarePassive(q.newQueue, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("пассивное объявление %s: %v", q.newQueue, err)
	}
	if newQ.Messages != 1 {
		t.Errorf("%s содержит %d сообщений, ожидаю 1 (requeue)", q.newQueue, newQ.Messages)
	}
	dlqQ, err := obsCh.QueueDeclarePassive(q.dlqQueue, false, false, false, false, nil)
	if err != nil {
		t.Fatalf("пассивное объявление %s: %v", q.dlqQueue, err)
	}
	if dlqQ.Messages != 0 {
		t.Errorf("%s содержит %d сообщений, ожидаю 0", q.dlqQueue, dlqQ.Messages)
	}
}
