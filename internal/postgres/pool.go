package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"payment-processing/internal/config"
)

// poolPingTimeout — предел проверки доступности БД при создании пула:
// процесс должен быстро упасть на недоступной БД, а не висеть.
const poolPingTimeout = 5 * time.Second

// NewPool создаёт пул соединений pgxpool из конфигурации (размеры —
// PGX_POOL_MAX_CONNS / PGX_POOL_MIN_CONNS; при 0 max вычисляется по
// профилю процесса, см. config.PoolMaxConnsOrDefault) и проверяет
// доступность БД вызовом Ping с ограниченным по времени ctx. При ошибке
// созданный пул закрывается.
func NewPool(ctx context.Context, cfg *config.Config, profile config.ProcessProfile) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN())
	if err != nil {
		return nil, fmt.Errorf("postgres: parse config: %w", err)
	}
	poolCfg.MaxConns = int32(cfg.PoolMaxConnsOrDefault(profile))
	if cfg.PGXPoolMinConns > 0 {
		poolCfg.MinConns = int32(cfg.PGXPoolMinConns)
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: new pool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, poolPingTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping pool: %w", err)
	}
	return pool, nil
}
