// Package db содержит слой доступа к данным data-service: пул соединений
// PostgreSQL (pgxpool) и репозитории поверх нативного SQL (без ORM).
package db

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"lumenkey/internal/config"
)

// defaultPingTimeout — таймаут проверки соединения с PostgreSQL при создании пула.
const defaultPingTimeout = 3 * time.Second

// Env-переменные с учётными данными PostgreSQL. В config.json пароля нет.
const (
	envPostgresUser     = "POSTGRES_USER"
	envPostgresPassword = "POSTGRES_PASSWORD"
)

// Querier — минимальный набор методов БД, нужный репозиториям.
// Реализуют *pgxpool.Pool (прод) и pgxmock.PgxPoolIface (тесты).
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// *pgxpool.Pool должен удовлетворять Querier — иначе NewUserRepository(pool) не соберётся.
var _ Querier = (*pgxpool.Pool)(nil)

// NewPool создаёт пул соединений PostgreSQL и проверяет доступность БД (Ping).
// DSN собирается из cfg (host, port, db, sslmode) и env POSTGRES_USER/POSTGRES_PASSWORD.
// При ошибке Ping пул закрывается; успешный пул закрывает вызывающий код (pool.Close()).
func NewPool(ctx context.Context, cfg config.PostgresConfig) (*pgxpool.Pool, error) {
	dsn, err := buildDSN(cfg)
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, defaultPingTimeout)
	defer cancel()

	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return pool, nil
}

// buildDSN собирает строку подключения из конфига и env.
// Пароль не попадает в текст ошибок и не логируется.
func buildDSN(cfg config.PostgresConfig) (string, error) {
	if cfg.Host == "" {
		return "", fmt.Errorf("postgres.host is empty")
	}
	if cfg.Port <= 0 || cfg.Port > 65535 {
		return "", fmt.Errorf("postgres.port must be in 1..65535, got %d", cfg.Port)
	}
	if cfg.DB == "" {
		return "", fmt.Errorf("postgres.db is empty")
	}

	user := os.Getenv(envPostgresUser)
	if user == "" {
		return "", fmt.Errorf("env %s is empty", envPostgresUser)
	}
	password := os.Getenv(envPostgresPassword)
	if password == "" {
		return "", fmt.Errorf("env %s is empty", envPostgresPassword)
	}

	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, password),
		Host:   net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:   "/" + cfg.DB,
	}
	if cfg.SSLMode != "" {
		q := u.Query()
		q.Set("sslmode", cfg.SSLMode)
		u.RawQuery = q.Encode()
	}

	return u.String(), nil
}
