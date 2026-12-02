// Package config — единая конфигурация всех процессов (api, consumer, relay,
// webhook-receiver), загружаемая из переменных окружения (спецификация §2
// и §14.2). Обязательные переменные, отсутствующие в окружении, возвращают
// одну сводную ошибку при старте.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"time"
)

// Config — настройки, загруженные из переменных окружения.
type Config struct {
	// Ключ X-API-Key для REST API.
	APIKey string

	// PostgreSQL.
	PostgresUser     string
	PostgresPassword string
	PostgresHost     string
	PostgresPort     int
	PostgresDB       string

	// RabbitMQ.
	RabbitMQUser     string
	RabbitMQPassword string
	RabbitMQHost     string
	RabbitMQPort     int

	// Диспетчер вебхуков (relay).
	WebhookMaxAttempts          int
	WebhookBackoffInitial       time.Duration
	WebhookBackoffMax           time.Duration
	WebhookHTTPTimeout          time.Duration
	WebhookDispatchPollInterval time.Duration
	WebhookDispatchBatchSize    int
	WebhookDispatchConcurrency  int

	// Обработка платежей (consumer): ретраи через payments.new.retry.
	ProcessingMaxRetries   int
	ProcessingRetryInitial time.Duration
	ProcessingRetryMax     time.Duration

	// Порты процессов.
	APIPort             int
	WebhookReceiverPort int
	// HealthPort — порт сервера здоровья consumer/relay; 0 — переменная не
	// задана, использовать дефолт процесса (consumer 8081, relay 8082).
	HealthPort   int
	PprofEnabled bool

	// Пул pgx: 0 — дефолт по профилю процесса (PoolMaxConnsOrDefault);
	// min: 0 — дефолт pgxpool.
	PGXPoolMaxConns int
	PGXPoolMinConns int

	// QoS consumer: prefetch канала и размер пула воркеров.
	ConsumerPrefetch    int
	ConsumerConcurrency int

	// PublishConfirmTimeout — максимальное время ожидания publisher
	// confirm от брокера (publisher.go).
	PublishConfirmTimeout time.Duration

	// DBOperationTimeout — таймаут отдельной операции БД в consumer и
	// relay (DB_OPERATION_TIMEOUT_SECONDS): повесившаяся операция
	// прерывается и ретраится как транзиентная (DeadlineExceeded).
	// Load требует положительное значение.
	DBOperationTimeout time.Duration

	// ShutdownDrainTimeout — время на завершение in-flight сообщений
	// consumer при штатной остановке (SHUTDOWN_DRAIN_TIMEOUT_SECONDS);
	// по таймауту workCtx отменяется и сообщения requeue'ятся.
	ShutdownDrainTimeout time.Duration

	// Outbox-релей (relay).
	OutboxPollInterval time.Duration
	OutboxBatchSize    int
}

// ProcessProfile — профиль процесса; определяет дефолты параметров,
// зависящие от параллельности конкретного процесса (см.
// Config.PoolMaxConnsOrDefault).
type ProcessProfile string

const (
	ProfileAPI             ProcessProfile = "api"
	ProfileConsumer        ProcessProfile = "consumer"
	ProfileRelay           ProcessProfile = "relay"
	ProfileWebhookReceiver ProcessProfile = "webhook-receiver"
)

// requiredKeysByProfile — обязательные переменные по профилю процесса:
// процесс не требует секретов, которые ему не нужны (B6/F28): api —
// API_KEY + PostgreSQL, consumer/relay — PostgreSQL + RabbitMQ,
// webhook-receiver — обязательных переменных нет (только порт).
var (
	requiredKeysDBAndBroker = []string{
		"POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB",
		"RABBITMQ_DEFAULT_USER", "RABBITMQ_DEFAULT_PASS",
	}
	requiredKeysByProfile = map[ProcessProfile][]string{
		ProfileAPI: {
			"API_KEY",
			"POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB",
		},
		ProfileConsumer:        requiredKeysDBAndBroker,
		ProfileRelay:           requiredKeysDBAndBroker,
		ProfileWebhookReceiver: nil,
	}
)

// envSource — доступ к переменным окружения; вынесен для тестируемости load.
type envSource func(key string) (string, bool)

// Load читает конфигурацию из переменных окружения для процесса с
// профилем profile. Обязательные переменные зависят от профиля (см.
// requiredKeysByProfile): процесс не требует секретов, которые ему не
// нужны. Остальные переменные читаются всегда (с дефолтами), диапазоны
// всех значений валидируются; нарушение — одна сводная ошибка при старте.
func Load(profile ProcessProfile) (*Config, error) {
	return load(profile, os.LookupEnv)
}

func load(profile ProcessProfile, get envSource) (*Config, error) {
	cfg := &Config{}
	var errs []error

	str := func(key, def string) string {
		if v, ok := get(key); ok {
			return v
		}
		return def
	}
	// requiredStr — обязательная переменная: должна быть задана и
	// непустой (пустой API_KEY / пароль не отклонить на ранней стадии).
	requiredStr := func(key string) string {
		v, ok := get(key)
		if !ok {
			errs = append(errs, fmt.Errorf("missing required environment variable %s", key))
			return ""
		}
		if v == "" {
			errs = append(errs, fmt.Errorf("empty required environment variable %s", key))
			return ""
		}
		return v
	}
	intVar := func(key string, def int) int {
		if v, ok := get(key); ok {
			n, err := strconv.Atoi(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("environment variable %s: invalid integer %q", key, v))
				return def
			}
			return n
		}
		return def
	}
	// secVar — переменная с длительностью в секундах (допустимы дробные).
	secVar := func(key string, def time.Duration) time.Duration {
		if v, ok := get(key); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				errs = append(errs, fmt.Errorf("environment variable %s: invalid number of seconds %q", key, v))
				return def
			}
			return time.Duration(f * float64(time.Second))
		}
		return def
	}
	boolVar := func(key string, def bool) bool {
		if v, ok := get(key); ok {
			b, err := strconv.ParseBool(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("environment variable %s: invalid boolean %q", key, v))
				return def
			}
			return b
		}
		return def
	}

	required := make(map[string]bool, len(requiredKeysByProfile[profile]))
	for _, key := range requiredKeysByProfile[profile] {
		required[key] = true
	}
	// oneOf — ключ обязателен (задан и непуст) только для профилей, где
	// он входит в required; в остальных профилях процесс его не
	// использует — значение читается с дефолтом "".
	oneOf := func(key string) string {
		if required[key] {
			return requiredStr(key)
		}
		return str(key, "")
	}

	cfg.APIKey = oneOf("API_KEY")

	cfg.PostgresUser = oneOf("POSTGRES_USER")
	cfg.PostgresPassword = oneOf("POSTGRES_PASSWORD")
	cfg.PostgresHost = str("POSTGRES_HOST", "postgres")
	cfg.PostgresPort = intVar("POSTGRES_PORT", 5432)
	cfg.PostgresDB = oneOf("POSTGRES_DB")

	cfg.RabbitMQUser = oneOf("RABBITMQ_DEFAULT_USER")
	cfg.RabbitMQPassword = oneOf("RABBITMQ_DEFAULT_PASS")
	cfg.RabbitMQHost = str("RABBITMQ_HOST", "rabbitmq")
	cfg.RabbitMQPort = intVar("RABBITMQ_PORT", 5672)

	cfg.WebhookMaxAttempts = intVar("WEBHOOK_MAX_ATTEMPTS", 5)
	cfg.WebhookBackoffInitial = secVar("WEBHOOK_BACKOFF_INITIAL_SECONDS", 2*time.Second)
	cfg.WebhookBackoffMax = secVar("WEBHOOK_BACKOFF_MAX_SECONDS", 60*time.Second)
	cfg.WebhookHTTPTimeout = secVar("WEBHOOK_HTTP_TIMEOUT_SECONDS", 10*time.Second)
	cfg.WebhookDispatchPollInterval = secVar("WEBHOOK_DISPATCH_POLL_INTERVAL_SECONDS", 2*time.Second)
	cfg.WebhookDispatchBatchSize = intVar("WEBHOOK_DISPATCH_BATCH_SIZE", 100)
	cfg.WebhookDispatchConcurrency = intVar("WEBHOOK_DISPATCH_CONCURRENCY", 4)

	cfg.ProcessingMaxRetries = intVar("PROCESSING_MAX_RETRIES", 3)
	cfg.ProcessingRetryInitial = secVar("PROCESSING_RETRY_INITIAL_SECONDS", 5*time.Second)
	cfg.ProcessingRetryMax = secVar("PROCESSING_RETRY_MAX_SECONDS", 60*time.Second)

	cfg.APIPort = intVar("API_PORT", 8000)
	cfg.WebhookReceiverPort = intVar("WEBHOOK_RECEIVER_PORT", 9000)
	cfg.HealthPort = intVar("HEALTH_PORT", 0)
	cfg.PprofEnabled = boolVar("PPROF_ENABLED", false)

	cfg.PGXPoolMaxConns = intVar("PGX_POOL_MAX_CONNS", 0)
	cfg.PGXPoolMinConns = intVar("PGX_POOL_MIN_CONNS", 0)

	cfg.ConsumerPrefetch = intVar("CONSUMER_PREFETCH", 10)
	cfg.ConsumerConcurrency = intVar("CONSUMER_CONCURRENCY", 5)

	cfg.PublishConfirmTimeout = secVar("PUBLISH_CONFIRM_TIMEOUT_SECONDS", 10*time.Second)
	cfg.DBOperationTimeout = secVar("DB_OPERATION_TIMEOUT_SECONDS", 30*time.Second)
	cfg.ShutdownDrainTimeout = secVar("SHUTDOWN_DRAIN_TIMEOUT_SECONDS", 15*time.Second)

	cfg.OutboxPollInterval = secVar("OUTBOX_POLL_INTERVAL_SECONDS", 5*time.Second)
	cfg.OutboxBatchSize = intVar("OUTBOX_BATCH_SIZE", 100)

	// Валидация диапазонов: таймауты, попытки и размеры — положительные
	// (ноль/отрицательное значение — конфигурационная ошибка, а не
	// «выключено»), порты — 1..65535 (HEALTH_PORT: 0 — «не задан»,
	// дефолт процесса), размеры пула pgx — неотрицательные (0 — дефолт).
	posInt := func(key string, v int) {
		if v <= 0 {
			errs = append(errs, fmt.Errorf("environment variable %s: must be positive, got %d", key, v))
		}
	}
	posDur := func(key string, v time.Duration) {
		if v <= 0 {
			errs = append(errs, fmt.Errorf("environment variable %s: must be positive, got %s", key, v))
		}
	}
	portRange := func(key string, v int) {
		if v < 1 || v > 65535 {
			errs = append(errs, fmt.Errorf("environment variable %s: must be in range 1-65535, got %d", key, v))
		}
	}
	nonNeg := func(key string, v int) {
		if v < 0 {
			errs = append(errs, fmt.Errorf("environment variable %s: must be non-negative, got %d", key, v))
		}
	}

	posInt("WEBHOOK_MAX_ATTEMPTS", cfg.WebhookMaxAttempts)
	posDur("WEBHOOK_BACKOFF_INITIAL_SECONDS", cfg.WebhookBackoffInitial)
	posDur("WEBHOOK_BACKOFF_MAX_SECONDS", cfg.WebhookBackoffMax)
	posDur("WEBHOOK_HTTP_TIMEOUT_SECONDS", cfg.WebhookHTTPTimeout)
	posDur("WEBHOOK_DISPATCH_POLL_INTERVAL_SECONDS", cfg.WebhookDispatchPollInterval)
	posInt("WEBHOOK_DISPATCH_BATCH_SIZE", cfg.WebhookDispatchBatchSize)
	posInt("WEBHOOK_DISPATCH_CONCURRENCY", cfg.WebhookDispatchConcurrency)

	posInt("PROCESSING_MAX_RETRIES", cfg.ProcessingMaxRetries)
	posDur("PROCESSING_RETRY_INITIAL_SECONDS", cfg.ProcessingRetryInitial)
	posDur("PROCESSING_RETRY_MAX_SECONDS", cfg.ProcessingRetryMax)

	portRange("API_PORT", cfg.APIPort)
	portRange("WEBHOOK_RECEIVER_PORT", cfg.WebhookReceiverPort)
	if cfg.HealthPort != 0 {
		portRange("HEALTH_PORT", cfg.HealthPort)
	}
	portRange("POSTGRES_PORT", cfg.PostgresPort)
	portRange("RABBITMQ_PORT", cfg.RabbitMQPort)

	posInt("CONSUMER_PREFETCH", cfg.ConsumerPrefetch)
	posInt("CONSUMER_CONCURRENCY", cfg.ConsumerConcurrency)

	posDur("PUBLISH_CONFIRM_TIMEOUT_SECONDS", cfg.PublishConfirmTimeout)
	posDur("DB_OPERATION_TIMEOUT_SECONDS", cfg.DBOperationTimeout)
	posDur("SHUTDOWN_DRAIN_TIMEOUT_SECONDS", cfg.ShutdownDrainTimeout)

	posDur("OUTBOX_POLL_INTERVAL_SECONDS", cfg.OutboxPollInterval)
	posInt("OUTBOX_BATCH_SIZE", cfg.OutboxBatchSize)

	nonNeg("PGX_POOL_MAX_CONNS", cfg.PGXPoolMaxConns)
	nonNeg("PGX_POOL_MIN_CONNS", cfg.PGXPoolMinConns)

	return cfg, errors.Join(errs...)
}

// PoolMaxConnsOrDefault возвращает PGX_POOL_MAX_CONNS; при 0 — дефолт,
// вычисленный из параллельности процесса: consumer —
// CONSUMER_CONCURRENCY+2 (воркеры + соединение служебных запросов), relay
// — WEBHOOK_DISPATCH_CONCURRENCY+3 (воркеры диспетчера + цикл outbox +
// служебные запросы), api — 10. Дефолт pgxpool max(4, NumCPU) меньше
// потребности процессов (consumer 6, relay 7 соединений).
func (c *Config) PoolMaxConnsOrDefault(profile ProcessProfile) int {
	if c.PGXPoolMaxConns > 0 {
		return c.PGXPoolMaxConns
	}
	switch profile {
	case ProfileConsumer:
		return c.ConsumerConcurrency + 2
	case ProfileRelay:
		return c.WebhookDispatchConcurrency + 3
	default:
		return 10
	}
}

// HealthPortOrDefault возвращает HEALTH_PORT или дефолт, заданный
// процессом (consumer 8081, relay 8082); 0 означает «не задан».
func (c *Config) HealthPortOrDefault(fallback int) int {
	if c.HealthPort != 0 {
		return c.HealthPort
	}
	return fallback
}

// DSN возвращает строку подключения PostgreSQL:
// postgresql://user:pass@host:port/db.
func (c *Config) DSN() string {
	return buildDSN("postgresql", c.PostgresUser, c.PostgresPassword,
		c.PostgresHost, c.PostgresPort, c.PostgresDB)
}

// AMQPURL возвращает строку подключения RabbitMQ: amqp://user:pass@host:port.
func (c *Config) AMQPURL() string {
	return buildDSN("amqp", c.RabbitMQUser, c.RabbitMQPassword, c.RabbitMQHost, c.RabbitMQPort, "")
}

func buildDSN(scheme, user, pass, host string, port int, path string) string {
	u := url.URL{
		Scheme: scheme,
		User:   url.UserPassword(user, pass),
		Host:   net.JoinHostPort(host, strconv.Itoa(port)),
	}
	if path != "" {
		u.Path = "/" + path
	}
	return u.String()
}
