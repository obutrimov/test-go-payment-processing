package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	migratepgx "github.com/golang-migrate/migrate/v4/database/pgx"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"payment-processing/internal/config"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Migrate применяет все неприменённые миграции (golang-migrate v4,
// SQL-файлы встроены через go:embed, драйвер — pgx поверх *sql.DB из
// pgx/v5 stdlib). База данных, уже находящаяся на актуальной версии,
// ошибкой не считается (migrate.ErrNoChange — возвращается nil).
//
// Ошибки закрытия ресурсов (m.Close) не маскируют успешную миграцию:
// к результату применяются только вместе с ошибкой самой миграции.
// Драйвер migrate сам закрывает *sql.DB (m.Close), но не пул под ним,
// поэтому пул закрывается здесь во всех ветках.
func Migrate(ctx context.Context, cfg *config.Config) error {
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN())
	if err != nil {
		return fmt.Errorf("postgres: migrate: parse config: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("postgres: migrate: new pool: %w", err)
	}
	defer pool.Close()

	driver, err := migratepgx.WithInstance(stdlib.OpenDBFromPool(pool), &migratepgx.Config{})
	if err != nil {
		return fmt.Errorf("postgres: migrate: init driver: %w", err)
	}

	source, err := iofs.New(migrationsFS, "migrations")
	if err != nil {
		_ = driver.Close()
		return fmt.Errorf("postgres: migrate: init source: %w", err)
	}

	m, err := migrate.NewWithInstance("iofs", source, "pgx", driver)
	if err != nil {
		_ = driver.Close()
		return fmt.Errorf("postgres: migrate: init: %w", err)
	}

	upErr := m.Up()
	srcCloseErr, dbCloseErr := m.Close()
	closeErr := errors.Join(srcCloseErr, dbCloseErr)
	if upErr == nil || errors.Is(upErr, migrate.ErrNoChange) {
		// Успешная миграция (или БД уже на актуальной версии) — не
		// ошибка: ошибки закрытия ресурсов её не маскируют.
		return nil
	}
	return errors.Join(fmt.Errorf("postgres: migrate up: %w", upErr), closeErr)
}
