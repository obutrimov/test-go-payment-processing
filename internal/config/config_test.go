package config

import (
	"strings"
	"testing"
	"time"
)

// baseEnv — все обязательные переменные (надмножество по всем профилям)
// с непустыми значениями.
func baseEnv() map[string]string {
	return map[string]string{
		"API_KEY":               "test-key",
		"POSTGRES_USER":         "user",
		"POSTGRES_PASSWORD":     "password",
		"POSTGRES_DB":           "payments",
		"RABBITMQ_DEFAULT_USER": "user",
		"RABBITMQ_DEFAULT_PASS": "password",
	}
}

// allRequiredKeys — надмножество обязательных переменных всех профилей.
var allRequiredKeys = []string{
	"API_KEY",
	"POSTGRES_USER",
	"POSTGRES_PASSWORD",
	"POSTGRES_DB",
	"RABBITMQ_DEFAULT_USER",
	"RABBITMQ_DEFAULT_PASS",
}

func envFrom(m map[string]string) envSource {
	return func(key string) (string, bool) {
		v, ok := m[key]
		return v, ok
	}
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// TestLoadRequiredPerProfile — обязательные переменные зависят от
// профиля (F28): отсутствующая/пустая обязательная — ошибка с именем
// переменной; ключ, не обязательный для профиля, — без ошибки.
func TestLoadRequiredPerProfile(t *testing.T) {
	profiles := []ProcessProfile{
		ProfileAPI, ProfileConsumer, ProfileRelay, ProfileWebhookReceiver,
	}
	for _, profile := range profiles {
		t.Run(string(profile), func(t *testing.T) {
			required := requiredKeysByProfile[profile]

			for _, key := range required {
				t.Run("missing "+key, func(t *testing.T) {
					m := baseEnv()
					delete(m, key)
					_, err := load(profile, envFrom(m))
					if err == nil {
						t.Fatalf("Load не вернул ошибку при отсутствующей %s", key)
					}
					if !strings.Contains(err.Error(), key) {
						t.Errorf("ошибка %q не упоминает %s", err, key)
					}
				})

				t.Run("empty "+key, func(t *testing.T) {
					m := baseEnv()
					m[key] = ""
					_, err := load(profile, envFrom(m))
					if err == nil {
						t.Fatalf("Load не вернул ошибку при пустом %s", key)
					}
					if !strings.Contains(err.Error(), key) {
						t.Errorf("ошибка %q не упоминает %s", err, key)
					}
				})
			}

			// Не обязательные для профиля ключи — без ошибки (процесс не
			// требует секретов, которые ему не нужны).
			for _, key := range allRequiredKeys {
				if contains(required, key) {
					continue
				}
				t.Run("optional "+key, func(t *testing.T) {
					m := baseEnv()
					delete(m, key)
					_, err := load(profile, envFrom(m))
					if err != nil {
						t.Fatalf("Load вернул ошибку при необязательной для профиля %s переменной %s: %v", profile, key, err)
					}
				})
			}

			t.Run("все обязательные заданы — без ошибки", func(t *testing.T) {
				cfg, err := load(profile, envFrom(baseEnv()))
				if err != nil {
					t.Fatalf("Load вернул ошибку: %v", err)
				}
				if cfg.PostgresDB != "payments" {
					t.Errorf("PostgresDB = %q, ожидаю payments", cfg.PostgresDB)
				}
			})
		})
	}
}

// TestLoadSecretsPerProfile — значения обязательных переменных читаются
// только у профилей, где они обязательны: у consumer API_KEY пуст, у api
// RABBITMQ_* пусты (значения из окружения не требуются).
func TestLoadSecretsPerProfile(t *testing.T) {
	apiCfg, err := load(ProfileAPI, envFrom(baseEnv()))
	if err != nil {
		t.Fatalf("Load(api) вернул ошибку: %v", err)
	}
	if apiCfg.APIKey != "test-key" {
		t.Errorf("api.APIKey = %q, ожидаю test-key", apiCfg.APIKey)
	}

	mConsumer := baseEnv()
	delete(mConsumer, "API_KEY")
	consumerCfg, err := load(ProfileConsumer, envFrom(mConsumer))
	if err != nil {
		t.Fatalf("Load(consumer) вернул ошибку: %v", err)
	}
	if consumerCfg.APIKey != "" {
		t.Errorf("consumer.APIKey = %q, ожидаю пустой (процесс ключ не использует)", consumerCfg.APIKey)
	}
	if consumerCfg.RabbitMQUser != "user" {
		t.Errorf("consumer.RabbitMQUser = %q, ожидаю user", consumerCfg.RabbitMQUser)
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := load(ProfileAPI, envFrom(baseEnv()))
	if err != nil {
		t.Fatalf("Load вернул ошибку: %v", err)
	}

	if cfg.PostgresHost != "postgres" || cfg.PostgresPort != 5432 {
		t.Errorf("PostgresHost/Port = %q/%d, ожидаю postgres/5432", cfg.PostgresHost, cfg.PostgresPort)
	}
	if cfg.RabbitMQHost != "rabbitmq" || cfg.RabbitMQPort != 5672 {
		t.Errorf("RabbitMQHost/Port = %q/%d, ожидаю rabbitmq/5672", cfg.RabbitMQHost, cfg.RabbitMQPort)
	}
	if cfg.HealthPort != 0 {
		t.Errorf("HealthPort = %d, ожидаю 0 (не задан)", cfg.HealthPort)
	}
	// A6: 0 — дефолт pgxpool (max: 4 или NumCPU, что больше; min: 0).
	if cfg.PGXPoolMaxConns != 0 || cfg.PGXPoolMinConns != 0 {
		t.Errorf("PGXPoolMaxConns/MinConns = %d/%d, ожидаю 0/0", cfg.PGXPoolMaxConns, cfg.PGXPoolMinConns)
	}
	// F27: pprof выключен по умолчанию.
	if cfg.PprofEnabled {
		t.Error("PprofEnabled = true, ожидаю false по умолчанию (F27)")
	}
	if cfg.ProcessingMaxRetries != 3 || cfg.ProcessingRetryInitial != 5*time.Second || cfg.ProcessingRetryMax != 60*time.Second {
		t.Errorf("processing retry = %d/%s/%s, ожидаю 3/5s/60s",
			cfg.ProcessingMaxRetries, cfg.ProcessingRetryInitial, cfg.ProcessingRetryMax)
	}
}

// TestLoadPprof — PPROF_ENABLED: дефолт false, явный true — включено,
// некорректное значение — ошибка.
func TestLoadPprof(t *testing.T) {
	t.Run("явный true — включено", func(t *testing.T) {
		m := baseEnv()
		m["PPROF_ENABLED"] = "true"
		cfg, err := load(ProfileAPI, envFrom(m))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		if !cfg.PprofEnabled {
			t.Error("PprofEnabled = false, ожидаю true при PPROF_ENABLED=true")
		}
	})

	t.Run("некорректное значение — ошибка", func(t *testing.T) {
		m := baseEnv()
		m["PPROF_ENABLED"] = "not-a-bool"
		_, err := load(ProfileAPI, envFrom(m))
		if err == nil {
			t.Fatal("Load не вернул ошибку при PPROF_ENABLED=not-a-bool")
		}
		if !strings.Contains(err.Error(), "PPROF_ENABLED") {
			t.Errorf("ошибка %q не упоминает PPROF_ENABLED", err)
		}
	})
}

// TestLoadRanges — валидация диапазонов при Load (F29): таймауты,
// попытки и размеры — положительные, порты — 1..65535 (HEALTH_PORT: 0 —
// «не задан»), размеры пула pgx — неотрицательные (0 — дефолт).
func TestLoadRanges(t *testing.T) {
	bad := []struct {
		key string
		val string
	}{
		{"WEBHOOK_MAX_ATTEMPTS", "0"},
		{"WEBHOOK_MAX_ATTEMPTS", "-1"},
		{"WEBHOOK_BACKOFF_INITIAL_SECONDS", "0"},
		{"WEBHOOK_BACKOFF_MAX_SECONDS", "-5"},
		{"WEBHOOK_HTTP_TIMEOUT_SECONDS", "0"},
		{"WEBHOOK_DISPATCH_POLL_INTERVAL_SECONDS", "0"},
		{"WEBHOOK_DISPATCH_BATCH_SIZE", "0"},
		{"WEBHOOK_DISPATCH_CONCURRENCY", "-1"},
		{"PROCESSING_MAX_RETRIES", "0"},
		{"PROCESSING_RETRY_INITIAL_SECONDS", "0"},
		{"PROCESSING_RETRY_MAX_SECONDS", "-1"},
		{"PUBLISH_CONFIRM_TIMEOUT_SECONDS", "0"},
		{"DB_OPERATION_TIMEOUT_SECONDS", "0"},
		{"SHUTDOWN_DRAIN_TIMEOUT_SECONDS", "-0.5"},
		{"OUTBOX_POLL_INTERVAL_SECONDS", "0"},
		{"OUTBOX_BATCH_SIZE", "-100"},
		{"CONSUMER_PREFETCH", "0"},
		{"CONSUMER_CONCURRENCY", "-5"},
		{"API_PORT", "0"},
		{"API_PORT", "70000"},
		{"WEBHOOK_RECEIVER_PORT", "0"},
		{"WEBHOOK_RECEIVER_PORT", "99999"},
		{"HEALTH_PORT", "70000"},
		{"POSTGRES_PORT", "0"},
		{"POSTGRES_PORT", "65536"},
		{"RABBITMQ_PORT", "0"},
		{"PGX_POOL_MAX_CONNS", "-1"},
		{"PGX_POOL_MIN_CONNS", "-1"},
	}
	for _, tc := range bad {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			m := baseEnv()
			m[tc.key] = tc.val
			_, err := load(ProfileAPI, envFrom(m))
			if err == nil {
				t.Fatalf("Load не вернул ошибку при %s=%s", tc.key, tc.val)
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Errorf("ошибка %q не упоминает %s", err, tc.key)
			}
		})
	}

	// Граничные допустимые значения — без ошибки.
	good := map[string]string{
		"WEBHOOK_MAX_ATTEMPTS":           "1",
		"WEBHOOK_HTTP_TIMEOUT_SECONDS":   "0.5",
		"WEBHOOK_DISPATCH_CONCURRENCY":   "1",
		"CONSUMER_PREFETCH":              "1",
		"CONSUMER_CONCURRENCY":           "1",
		"DB_OPERATION_TIMEOUT_SECONDS":   "0.1",
		"SHUTDOWN_DRAIN_TIMEOUT_SECONDS": "1",
		"API_PORT":                       "1",
		"WEBHOOK_RECEIVER_PORT":          "65535",
		"POSTGRES_PORT":                  "1",
		"RABBITMQ_PORT":                  "65535",
		"HEALTH_PORT":                    "0",
		"PGX_POOL_MAX_CONNS":             "0",
		"PGX_POOL_MIN_CONNS":             "0",
	}
	t.Run("граничные допустимые значения", func(t *testing.T) {
		m := baseEnv()
		for k, v := range good {
			m[k] = v
		}
		if _, err := load(ProfileAPI, envFrom(m)); err != nil {
			t.Fatalf("Load вернул ошибку на допустимых граничных значениях: %v", err)
		}
	})
}

func TestLoadHealthPort(t *testing.T) {
	t.Run("не задан — дефолт процесса", func(t *testing.T) {
		cfg, err := load(ProfileAPI, envFrom(baseEnv()))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		if got := cfg.HealthPortOrDefault(8081); got != 8081 {
			t.Errorf("HealthPortOrDefault(8081) = %d, ожидаю 8081", got)
		}
	})

	t.Run("задан — используется", func(t *testing.T) {
		m := baseEnv()
		m["HEALTH_PORT"] = "9999"
		cfg, err := load(ProfileAPI, envFrom(m))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		if cfg.HealthPort != 9999 {
			t.Errorf("HealthPort = %d, ожидаю 9999", cfg.HealthPort)
		}
		if got := cfg.HealthPortOrDefault(8081); got != 9999 {
			t.Errorf("HealthPortOrDefault(8081) = %d, ожидаю 9999", got)
		}
	})

	t.Run("некорректное значение — ошибка", func(t *testing.T) {
		m := baseEnv()
		m["HEALTH_PORT"] = "abc"
		_, err := load(ProfileAPI, envFrom(m))
		if err == nil {
			t.Fatal("Load не вернул ошибку при HEALTH_PORT=abc")
		}
		if !strings.Contains(err.Error(), "HEALTH_PORT") {
			t.Errorf("ошибка %q не упоминает HEALTH_PORT", err)
		}
	})
}

func TestLoadPGXPool(t *testing.T) {
	m := baseEnv()
	m["PGX_POOL_MAX_CONNS"] = "16"
	m["PGX_POOL_MIN_CONNS"] = "2"
	cfg, err := load(ProfileAPI, envFrom(m))
	if err != nil {
		t.Fatalf("Load вернул ошибку: %v", err)
	}
	if cfg.PGXPoolMaxConns != 16 || cfg.PGXPoolMinConns != 2 {
		t.Errorf("PGXPoolMaxConns/MinConns = %d/%d, ожидаю 16/2", cfg.PGXPoolMaxConns, cfg.PGXPoolMinConns)
	}
}

// TestPoolMaxConnsOrDefault — при PGX_POOL_MAX_CONNS=0 дефолт вычисляется
// из параллельности процесса; явно заданное значение — приоритетнее.
func TestPoolMaxConnsOrDefault(t *testing.T) {
	t.Run("PGX_POOL_MAX_CONNS=0 — дефолт по профилю", func(t *testing.T) {
		cfg, err := load(ProfileAPI, envFrom(baseEnv()))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		// consumer: CONSUMER_CONCURRENCY(5) + 2
		if got := cfg.PoolMaxConnsOrDefault(ProfileConsumer); got != cfg.ConsumerConcurrency+2 {
			t.Errorf("consumer: PoolMaxConnsOrDefault = %d, ожидаю %d", got, cfg.ConsumerConcurrency+2)
		}
		// relay: WEBHOOK_DISPATCH_CONCURRENCY(4) + 3
		if got := cfg.PoolMaxConnsOrDefault(ProfileRelay); got != cfg.WebhookDispatchConcurrency+3 {
			t.Errorf("relay: PoolMaxConnsOrDefault = %d, ожидаю %d", got, cfg.WebhookDispatchConcurrency+3)
		}
		if got := cfg.PoolMaxConnsOrDefault(ProfileAPI); got != 10 {
			t.Errorf("api: PoolMaxConnsOrDefault = %d, ожидаю 10", got)
		}
	})

	t.Run("PARALLELISM выше — дефолт следует за ней", func(t *testing.T) {
		m := baseEnv()
		m["CONSUMER_CONCURRENCY"] = "20"
		m["WEBHOOK_DISPATCH_CONCURRENCY"] = "7"
		cfg, err := load(ProfileAPI, envFrom(m))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		if got := cfg.PoolMaxConnsOrDefault(ProfileConsumer); got != 22 {
			t.Errorf("consumer: PoolMaxConnsOrDefault = %d, ожидаю 22", got)
		}
		if got := cfg.PoolMaxConnsOrDefault(ProfileRelay); got != 10 {
			t.Errorf("relay: PoolMaxConnsOrDefault = %d, ожидаю 10", got)
		}
	})

	t.Run("явно заданное значение — приоритетнее", func(t *testing.T) {
		m := baseEnv()
		m["PGX_POOL_MAX_CONNS"] = "16"
		cfg, err := load(ProfileAPI, envFrom(m))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		for _, p := range []ProcessProfile{ProfileAPI, ProfileConsumer, ProfileRelay} {
			if got := cfg.PoolMaxConnsOrDefault(p); got != 16 {
				t.Errorf("PoolMaxConnsOrDefault(%s) = %d, ожидаю 16", p, got)
			}
		}
	})
}

// TestLoadOperationTimeouts — DB_OPERATION_TIMEOUT_SECONDS (операции БД
// в consumer/relay) и SHUTDOWN_DRAIN_TIMEOUT_SECONDS (дрейн in-flight
// при остановке consumer'а): дефолты 30с/15с и переопределение.
func TestLoadOperationTimeouts(t *testing.T) {
	t.Run("дефолты", func(t *testing.T) {
		cfg, err := load(ProfileConsumer, envFrom(baseEnv()))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		if cfg.DBOperationTimeout != 30*time.Second {
			t.Errorf("DBOperationTimeout = %s, ожидаю 30s", cfg.DBOperationTimeout)
		}
		if cfg.ShutdownDrainTimeout != 15*time.Second {
			t.Errorf("ShutdownDrainTimeout = %s, ожидаю 15s", cfg.ShutdownDrainTimeout)
		}
	})

	t.Run("заданы — используются", func(t *testing.T) {
		m := baseEnv()
		m["DB_OPERATION_TIMEOUT_SECONDS"] = "7.5"
		m["SHUTDOWN_DRAIN_TIMEOUT_SECONDS"] = "5"
		cfg, err := load(ProfileConsumer, envFrom(m))
		if err != nil {
			t.Fatalf("Load вернул ошибку: %v", err)
		}
		if cfg.DBOperationTimeout != 7500*time.Millisecond {
			t.Errorf("DBOperationTimeout = %s, ожидаю 7.5s", cfg.DBOperationTimeout)
		}
		if cfg.ShutdownDrainTimeout != 5*time.Second {
			t.Errorf("ShutdownDrainTimeout = %s, ожидаю 5s", cfg.ShutdownDrainTimeout)
		}
	})

	for _, key := range []string{"DB_OPERATION_TIMEOUT_SECONDS", "SHUTDOWN_DRAIN_TIMEOUT_SECONDS"} {
		t.Run("некорректное "+key, func(t *testing.T) {
			m := baseEnv()
			m[key] = "abc"
			_, err := load(ProfileConsumer, envFrom(m))
			if err == nil {
				t.Fatalf("Load не вернул ошибку при %s=abc", key)
			}
			if !strings.Contains(err.Error(), key) {
				t.Errorf("ошибка %q не упоминает %s", err, key)
			}
		})
	}
}

// TestLoadWebhookReceiverProfile — профиль webhook-receiver: обязательных
// переменных нет, единственный параметр — порт с дефолтом 9000.
func TestLoadWebhookReceiverProfile(t *testing.T) {
	cfg, err := load(ProfileWebhookReceiver, envFrom(map[string]string{}))
	if err != nil {
		t.Fatalf("Load(webhook-receiver) без окружения вернул ошибку: %v", err)
	}
	if cfg.WebhookReceiverPort != 9000 {
		t.Errorf("WebhookReceiverPort = %d, ожидаю дефолт 9000", cfg.WebhookReceiverPort)
	}

	m := map[string]string{"WEBHOOK_RECEIVER_PORT": "9100"}
	cfg, err = load(ProfileWebhookReceiver, envFrom(m))
	if err != nil {
		t.Fatalf("Load(webhook-receiver) вернул ошибку: %v", err)
	}
	if cfg.WebhookReceiverPort != 9100 {
		t.Errorf("WebhookReceiverPort = %d, ожидаю 9100", cfg.WebhookReceiverPort)
	}
}
