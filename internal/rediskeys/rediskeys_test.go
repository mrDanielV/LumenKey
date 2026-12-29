// Package rediskeys_test содержит тесты для пакета rediskeys.
package rediskeys_test

import (
	"testing"

	"lumenkey/internal/rediskeys"
)

// TestSessionPrefix — префикс ключа сессии зафиксирован контрактом Redis.
func TestSessionPrefix(t *testing.T) {
	const want = "session:"
	if rediskeys.SessionPrefix != want {
		t.Errorf("ожидали SessionPrefix=%q, получили %q", want, rediskeys.SessionPrefix)
	}
}

// TestSession — ключ сессии формируется как session:{token}.
func TestSession(t *testing.T) {
	tests := []struct {
		name  string
		token string
		want  string
	}{
		{name: "обычный токен", token: "abc123", want: "session:abc123"},
		{name: "пустой токен", token: "", want: "session:"},
		{name: "токен со спецсимволами", token: "a-b_c.d", want: "session:a-b_c.d"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := rediskeys.Session(tt.token); got != tt.want {
				t.Errorf("ожидали Session(%q)=%q, получили %q", tt.token, tt.want, got)
			}
		})
	}
}
