package postgres

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	migratepgx "github.com/golang-migrate/migrate/v4/database/pgx"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// newMigrateInstance — экземпляр golang-migrate над встроенными
// миграциями (та же настройка, что в Migrate; для проверки down/up).
func newMigrateInstance(t *testing.T, dsn string) *migrate.Migrate {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("создание пула: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("проверка доступности БД: %v", err)
	}
	driver, err := migratepgx.WithInstance(stdlib.OpenDBFromPool(pool), &migratepgx.Config{})
	if err != nil {
		pool.Close()
		t.Fatalf("инициализация драйвера: %v", err)
	}
	source, err := iofs.New(migrationsFS, "migrations")
	if err != nil {
		_ = driver.Close()
		pool.Close()
		t.Fatalf("инициализация источника: %v", err)
	}
	m, err := migrate.NewWithInstance("iofs", source, "pgx", driver)
	if err != nil {
		_ = driver.Close()
		pool.Close()
		t.Fatalf("инициализация migrate: %v", err)
	}
	// Драйвер закрывает *sql.DB (m.Close), но не пул под ним.
	t.Cleanup(func() {
		_, _ = m.Close()
		pool.Close()
	})
	return m
}

// migrationTestDBName — отдельная БД для теста миграций. Общий payments
// используют параллельно другие пакеты (go test ./... гонит бинарии тестов
// одновременно): down этого теста переводит общий schema_migrations на
// версию 1, и Migrate чужого бинария, попавший в это окно, применяет 0002
// сам — повторный up возвращает "no change".
const migrationTestDBName = "payments_migration_test"

// newMigrationTestPool — свежая отдельная БД (DROP/CREATE через
// maintenance-БД postgres) с применёнными миграциями и пул к ней для
// проверок. Возвращает также DSN отдельной БД для newMigrateInstance.
func newMigrationTestPool(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	base, err := url.Parse(testDatabaseURL())
	if err != nil {
		t.Fatalf("разбор DSN %q: %v", testDatabaseURL(), err)
	}
	if base.User == nil {
		t.Fatalf("DSN %q: не указан пользователь", testDatabaseURL())
	}
	admin := *base
	admin.Path = "/postgres"
	adminDSN := admin.String()
	base.Path = "/" + migrationTestDBName
	dsn := base.String()

	adminPool, err := pgxpool.New(context.Background(), adminDSN)
	if err != nil {
		t.Fatalf("подключение к maintenance-БД: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := adminPool.Exec(ctx, "DROP DATABASE IF EXISTS "+migrationTestDBName+" WITH (FORCE)"); err != nil {
		adminPool.Close()
		t.Fatalf("DROP DATABASE %s: %v", migrationTestDBName, err)
	}
	if _, err := adminPool.Exec(ctx, "CREATE DATABASE "+migrationTestDBName); err != nil {
		adminPool.Close()
		t.Fatalf("CREATE DATABASE %s: %v", migrationTestDBName, err)
	}
	adminPool.Close()

	migrateTestDB(t, dsn) // в свежую БД применяет 0001 и 0002

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("создание пула: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		adminPool, err := pgxpool.New(context.Background(), adminDSN)
		if err != nil {
			return
		}
		defer adminPool.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		// FORCE: на отдельной БД не должно быть живых соединений, но
		// после сбоев ранего прогона они могут остаться.
		_, _ = adminPool.Exec(ctx, "DROP DATABASE IF EXISTS "+migrationTestDBName+" WITH (FORCE)")
	})
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("проверка доступности БД: %v", err)
	}
	return pool, dsn
}

// TestMigration0002IdempotencyIndex — миграция 0002: up убирает лишний
// индекс ix_payments_idempotency_key (уникальность держит UNIQUE-
// ограничение колонки), down восстанавливает его. Тест идёт на отдельной
// свежей БД (newMigrationTestPool), не на общем payments.
func TestMigration0002IdempotencyIndex(t *testing.T) {
	requireIntegration(t)
	pool, dsn := newMigrationTestPool(t) // применяет все миграции (up до актуальной)

	indexExists := func() bool {
		return countWhere(t, pool,
			`SELECT count(*) FROM pg_indexes WHERE indexname = 'ix_payments_idempotency_key'`) == 1
	}

	t.Run("up: лишний индекс убран, UNIQUE-ограничение на месте", func(t *testing.T) {
		if indexExists() {
			t.Fatal("индекс ix_payments_idempotency_key должен быть убран миграцией 0002")
		}
		if countWhere(t, pool,
			`SELECT count(*) FROM pg_constraint WHERE conname = 'payments_idempotency_key_key'`) != 1 {
			t.Fatal("UNIQUE-ограничение payments_idempotency_key_key должно остаться")
		}
	})

	t.Run("down на один шаг: индекс восстановлен", func(t *testing.T) {
		m := newMigrateInstance(t, dsn)
		if err := m.Steps(-1); err != nil {
			t.Fatalf("migrate steps(-1): %v", err)
		}
		if !indexExists() {
			t.Fatal("steps(-1) должен восстановить индекс ix_payments_idempotency_key")
		}
		// Схема 0001 при этом цела.
		if countWhere(t, pool, `SELECT count(*) FROM information_schema.tables WHERE table_name = 'payments'`) != 1 {
			t.Fatal("таблица payments должна остаться")
		}
	})

	t.Run("повторный up: индекс снова убран", func(t *testing.T) {
		m := newMigrateInstance(t, dsn)
		if err := m.Up(); err != nil {
			t.Fatalf("migrate up: %v", err)
		}
		if indexExists() {
			t.Fatal("up должен снова убрать индекс ix_payments_idempotency_key")
		}
	})
}
