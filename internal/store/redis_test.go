// Package store_test содержит тесты для пакета store.
package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"lumenkey/internal/config"
	"lumenkey/internal/store"
)

// testRedisTTL — TTL записей в тестах Redis-хранилища.
const testRedisTTL = time.Hour

// newTestRedisStore поднимает miniredis и RedisStore поверх него.
// Docker для этих тестов не нужен.
func newTestRedisStore(t *testing.T) (*store.RedisStore, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	st := store.NewRedisStoreWithClient(client, testRedisTTL)
	t.Cleanup(func() { _ = st.Close() })

	return st, mr
}

// TestRedisStore_SetAndGetRoundTrip — запись и чтение статусов pending/done/error.
func TestRedisStore_SetAndGetRoundTrip(t *testing.T) {
	st, _ := newTestRedisStore(t)
	ctx := context.Background()

	tests := []struct {
		name   string
		taskID string
		task   store.Task
	}{
		{name: "pending", taskID: "task-pending", task: store.Task{Status: "pending"}},
		{name: "done с data", taskID: "task-done", task: store.Task{Status: "done", Data: "ответ от ИИ"}},
		{name: "error с error", taskID: "task-error", task: store.Task{Status: "error", Error: "DeepSeek API error: 401"}},
		{name: "data и error вместе", taskID: "task-both", task: store.Task{Status: "error", Data: "черновик", Error: "сбой"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := st.Set(ctx, tc.taskID, tc.task); err != nil {
				t.Fatalf("ожидали отсутствие ошибки при записи, получили %v", err)
			}

			got, ok, err := st.Get(ctx, tc.taskID)
			if err != nil {
				t.Fatalf("ожидали отсутствие ошибки при чтении, получили %v", err)
			}
			if !ok {
				t.Fatalf("ожидали ok=true для %s, получили false", tc.taskID)
			}
			if got != tc.task {
				t.Errorf("ожидали %+v, получили %+v", tc.task, got)
			}
		})
	}
}

// TestRedisStore_KeyAndJSONFormat — проверяем ключ status:{task_id} и формат значения.
func TestRedisStore_KeyAndJSONFormat(t *testing.T) {
	st, mr := newTestRedisStore(t)
	ctx := context.Background()

	task := store.Task{Status: "done", Data: "ответ от ИИ"}
	if err := st.Set(ctx, "abc-123", task); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при записи, получили %v", err)
	}

	raw, err := mr.Get("status:abc-123")
	if err != nil {
		t.Fatalf("ожидали ключ status:abc-123 в Redis, получили ошибку: %v", err)
	}

	// Пустые поля не попадают в JSON (omitempty), data присутствует.
	const want = `{"status":"done","data":"ответ от ИИ"}`
	if raw != want {
		t.Errorf("ожидали значение %s, получили %s", want, raw)
	}
}

// TestRedisStore_GetNonExistent — неизвестный ключ даёт (zero, false, nil).
func TestRedisStore_GetNonExistent(t *testing.T) {
	st, _ := newTestRedisStore(t)

	got, ok, err := st.Get(context.Background(), "no-such-task")
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if ok {
		t.Errorf("ожидали ok=false для несуществующей задачи, получили true")
	}
	if got != (store.Task{}) {
		t.Errorf("ожидали пустую задачу, получили %+v", got)
	}
}

// TestRedisStore_TTL — запись живёт ровно TTL, после истечения Get даёт (zero, false, nil).
func TestRedisStore_TTL(t *testing.T) {
	st, mr := newTestRedisStore(t)
	ctx := context.Background()

	if err := st.Set(ctx, "task-ttl", store.Task{Status: "pending"}); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при записи, получили %v", err)
	}

	if ttl := mr.TTL("status:task-ttl"); ttl != testRedisTTL {
		t.Fatalf("ожидали TTL=%v, получили %v", testRedisTTL, ttl)
	}

	// Сдвигаем время miniredis за пределы TTL — ключ должен исчезнуть.
	mr.FastForward(testRedisTTL + time.Second)

	got, ok, err := st.Get(ctx, "task-ttl")
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки после истечения TTL, получили %v", err)
	}
	if ok {
		t.Errorf("ожидали ok=false после истечения TTL, получили true")
	}
	if got != (store.Task{}) {
		t.Errorf("ожидали пустую задачу после истечения TTL, получили %+v", got)
	}
}

// TestRedisStore_Unavailable — при недоступном Redis и Set, и Get возвращают ошибку.
func TestRedisStore_Unavailable(t *testing.T) {
	st, mr := newTestRedisStore(t)
	ctx := context.Background()

	// Гасим miniredis: имитируем недоступный Redis.
	mr.Close()

	if err := st.Set(ctx, "task-1", store.Task{Status: "pending"}); err == nil {
		t.Errorf("ожидали ошибку при записи в недоступный Redis, получили nil")
	}

	got, ok, err := st.Get(ctx, "task-1")
	if err == nil {
		t.Fatalf("ожидали ошибку при чтении из недоступного Redis, получили nil")
	}
	if ok {
		t.Errorf("ожидали ok=false при ошибке, получили true")
	}
	if got != (store.Task{}) {
		t.Errorf("ожидали пустую задачу при ошибке, получили %+v", got)
	}
}

// TestRedisStore_InvalidJSON — испорченное значение в Redis даёт ошибку разбора.
func TestRedisStore_InvalidJSON(t *testing.T) {
	st, mr := newTestRedisStore(t)

	if err := mr.Set("status:broken", "{not json"); err != nil {
		t.Fatalf("не удалось записать битое значение в miniredis: %v", err)
	}

	got, ok, err := st.Get(context.Background(), "broken")
	if err == nil {
		t.Fatalf("ожидали ошибку разбора JSON, получили nil")
	}
	if ok {
		t.Errorf("ожидали ok=false при ошибке разбора, получили true")
	}
	if got != (store.Task{}) {
		t.Errorf("ожидали пустую задачу при ошибке разбора, получили %+v", got)
	}
}

// TestRedisStore_NewFromConfig — конструктор из конфига: адрес и TTL берутся из RedisConfig.
func TestRedisStore_NewFromConfig(t *testing.T) {
	mr := miniredis.RunT(t)

	cfg := config.RedisConfig{Addr: mr.Addr(), TTLSeconds: 60, TSeconds: 3, WTSeconds: 5}
	st := store.NewRedisStore(cfg)
	t.Cleanup(func() { _ = st.Close() })

	ctx := context.Background()
	if err := st.Set(ctx, "task-cfg", store.Task{Status: "pending"}); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при записи, получили %v", err)
	}

	if ttl := mr.TTL("status:task-cfg"); ttl != cfg.TTL() {
		t.Errorf("ожидали TTL=%v из конфига, получили %v", cfg.TTL(), ttl)
	}

	got, ok, err := st.Get(ctx, "task-cfg")
	if err != nil || !ok {
		t.Fatalf("ожидали успешное чтение, получили ok=%v err=%v", ok, err)
	}
	if got.Status != "pending" {
		t.Errorf("ожидали Status=pending, получили %q", got.Status)
	}
}

// TestRedisStore_Ping — доступный Redis отвечает на PING без ошибки.
func TestRedisStore_Ping(t *testing.T) {
	st, _ := newTestRedisStore(t)

	if err := st.Ping(context.Background()); err != nil {
		t.Errorf("ожидали отсутствие ошибки при Ping доступного Redis, получили %v", err)
	}
}

// TestRedisStore_PingUnavailable — при недоступном Redis Ping возвращает ошибку,
// чтобы API не стартовал без хранилища статусов.
func TestRedisStore_PingUnavailable(t *testing.T) {
	st, mr := newTestRedisStore(t)

	// Гасим miniredis: имитируем недоступный Redis.
	mr.Close()

	if err := st.Ping(context.Background()); err == nil {
		t.Errorf("ожидали ошибку при Ping недоступного Redis, получили nil")
	}
}

// TestRedisStore_PingRespectsContext — Ping учитывает дедлайн контекста.
func TestRedisStore_PingRespectsContext(t *testing.T) {
	st, _ := newTestRedisStore(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := st.Ping(ctx); err == nil {
		t.Errorf("ожидали ошибку при Ping с отменённым контекстом, получили nil")
	}
}

// TestRedisStore_Close — Close без ошибки, повторный Close тоже безопасен.
func TestRedisStore_Close(t *testing.T) {
	mr := miniredis.RunT(t)
	st := store.NewRedisStore(config.RedisConfig{Addr: mr.Addr(), TTLSeconds: 60})

	if err := st.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при Close, получили %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при повторном Close, получили %v", err)
	}
}
