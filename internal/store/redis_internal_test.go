// Package store содержит внутренний тест: проверяет, что NewRedisStore
// действительно применяет параметры секции redis из конфига.
package store

import (
	"testing"
	"time"

	"lumenkey/internal/config"
)

// TestNewRedisStore_AppliesConfig — адрес, таймауты dial/read/write и TTL
// берутся из RedisConfig (Timeout() и TTL()).
func TestNewRedisStore_AppliesConfig(t *testing.T) {
	cfg := config.RedisConfig{
		Addr:       "redis:6379",
		TTLSeconds: 100,
		TSeconds:   3,
		WTSeconds:  5,
	}

	st := NewRedisStore(cfg)
	t.Cleanup(func() { _ = st.Close() })

	opts := st.client.Options()
	if opts.Addr != cfg.Addr {
		t.Errorf("ожидали Addr=%q, получили %q", cfg.Addr, opts.Addr)
	}

	const wantTimeout = 3 * time.Second
	if opts.DialTimeout != wantTimeout {
		t.Errorf("ожидали DialTimeout=%v, получили %v", wantTimeout, opts.DialTimeout)
	}
	if opts.ReadTimeout != wantTimeout {
		t.Errorf("ожидали ReadTimeout=%v, получили %v", wantTimeout, opts.ReadTimeout)
	}
	if opts.WriteTimeout != wantTimeout {
		t.Errorf("ожидали WriteTimeout=%v, получили %v", wantTimeout, opts.WriteTimeout)
	}

	if st.ttl != cfg.TTL() {
		t.Errorf("ожидали TTL=%v, получили %v", cfg.TTL(), st.ttl)
	}
}
