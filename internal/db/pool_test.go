// Package db_test содержит тесты пакета db: пул PostgreSQL и репозитории.
package db_test

import (
	"context"
	"strings"
	"testing"

	"github.com/pashagolub/pgxmock/v4"

	"lumenkey/internal/config"
	"lumenkey/internal/db"
)

// newMockPool создаёт мок-пул pgxmock (удовлетворяет db.Querier).
func newMockPool(t *testing.T) pgxmock.PgxPoolIface {
	t.Helper()

	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatalf("не удалось создать pgxmock: %v", err)
	}
	return mock
}

// assertExpectations проверяет, что все ожидания мока выполнены.
func assertExpectations(t *testing.T, mock pgxmock.PgxPoolIface) {
	t.Helper()

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("не все ожидания pgxmock выполнены: %v", err)
	}
}

// testPostgresConfig — валидная секция postgres для тестов NewPool.
func testPostgresConfig() config.PostgresConfig {
	return config.PostgresConfig{Host: "127.0.0.1", Port: 5432, DB: "lumenkey", SSLMode: "disable"}
}

// TestNewPool_MissingEnv — без POSTGRES_USER/POSTGRES_PASSWORD пул не создаётся.
func TestNewPool_MissingEnv(t *testing.T) {
	tests := []struct {
		name       string
		user       string
		password   string
		wantSubstr string
	}{
		{name: "нет POSTGRES_USER", user: "", password: "secret", wantSubstr: "POSTGRES_USER"},
		{name: "нет POSTGRES_PASSWORD", user: "lumenkey", password: "", wantSubstr: "POSTGRES_PASSWORD"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("POSTGRES_USER", tt.user)
			t.Setenv("POSTGRES_PASSWORD", tt.password)

			pool, err := db.NewPool(context.Background(), testPostgresConfig())
			if err == nil {
				pool.Close()
				t.Fatalf("ожидали ошибку, получили пул %v", pool)
			}
			if pool != nil {
				t.Errorf("ожидали nil вместо пула, получили %v", pool)
			}
			if !strings.Contains(err.Error(), tt.wantSubstr) {
				t.Errorf("ожидали в ошибке %q, получили %q", tt.wantSubstr, err.Error())
			}
		})
	}
}

// TestNewPool_InvalidConfig — некорректная секция postgres даёт ошибку до подключения.
func TestNewPool_InvalidConfig(t *testing.T) {
	t.Setenv("POSTGRES_USER", "lumenkey")
	t.Setenv("POSTGRES_PASSWORD", "secret")

	tests := []struct {
		name       string
		cfg        config.PostgresConfig
		wantSubstr string
	}{
		{
			name:       "пустой host",
			cfg:        config.PostgresConfig{Port: 5432, DB: "lumenkey"},
			wantSubstr: "postgres.host",
		},
		{
			name:       "нулевой port",
			cfg:        config.PostgresConfig{Host: "postgres", DB: "lumenkey"},
			wantSubstr: "postgres.port",
		},
		{
			name:       "port больше 65535",
			cfg:        config.PostgresConfig{Host: "postgres", Port: 70000, DB: "lumenkey"},
			wantSubstr: "postgres.port",
		},
		{
			name:       "пустой db",
			cfg:        config.PostgresConfig{Host: "postgres", Port: 5432},
			wantSubstr: "postgres.db",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool, err := db.NewPool(context.Background(), tt.cfg)
			if err == nil {
				pool.Close()
				t.Fatalf("ожидали ошибку, получили пул %v", pool)
			}
			if pool != nil {
				t.Errorf("ожидали nil вместо пула, получили %v", pool)
			}
			if !strings.Contains(err.Error(), tt.wantSubstr) {
				t.Errorf("ожидали в ошибке %q, получили %q", tt.wantSubstr, err.Error())
			}
		})
	}
}

// TestNewPool_InvalidSSLMode — неизвестный sslmode отклоняется pgxpool.New.
func TestNewPool_InvalidSSLMode(t *testing.T) {
	t.Setenv("POSTGRES_USER", "lumenkey")
	t.Setenv("POSTGRES_PASSWORD", "secret")

	cfg := testPostgresConfig()
	cfg.SSLMode = "bogus"

	pool, err := db.NewPool(context.Background(), cfg)
	if err == nil {
		pool.Close()
		t.Fatalf("ожидали ошибку для sslmode=bogus, получили пул %v", pool)
	}
	if pool != nil {
		t.Errorf("ожидали nil вместо пула, получили %v", pool)
	}
}

// TestNewPool_Unreachable — недоступный хост даёт ошибку Ping; пароль не утекает в текст ошибки.
func TestNewPool_Unreachable(t *testing.T) {
	const password = "super-secret-password"
	t.Setenv("POSTGRES_USER", "lumenkey")
	t.Setenv("POSTGRES_PASSWORD", password)

	cfg := testPostgresConfig()
	cfg.Port = 1 // заведомо закрытый порт → connection refused без ожидания таймаута

	pool, err := db.NewPool(context.Background(), cfg)
	if err == nil {
		pool.Close()
		t.Fatalf("ожидали ошибку подключения к %s:%d, получили пул", cfg.Host, cfg.Port)
	}
	if pool != nil {
		t.Errorf("ожидали nil вместо пула, получили %v", pool)
	}
	if strings.Contains(err.Error(), password) {
		t.Errorf("пароль не должен попадать в текст ошибки: %v", err)
	}
}
