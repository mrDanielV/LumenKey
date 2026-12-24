package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"lumenkey/internal/config"
)

const (
	// statusKeyPrefix — префикс ключей статусов задач: status:{task_id}.
	statusKeyPrefix = "status:"
)

// redisTask — JSON-представление Task в Redis.
// Поля совпадают с контрактом статуса, пустые значения не сериализуются.
type redisTask struct {
	Status string `json:"status"`
	Data   string `json:"data,omitempty"`
	Error  string `json:"error,omitempty"`
}

// RedisStore — реализация TaskStore поверх Redis.
type RedisStore struct {
	client *redis.Client
	ttl    time.Duration

	// closeOnce делает Close идемпотентным: клиент go-redis на повторный
	// Close отвечает ошибкой "redis: client is closed".
	closeOnce sync.Once
	closeErr  error
}

// NewRedisStore создаёт хранилище статусов поверх Redis по настройкам из config.json.
// TTL берётся из cfg.TTL(), таймауты dial/read/write — из cfg.Timeout().
// Соединение устанавливается лениво, при первой операции.
func NewRedisStore(cfg config.RedisConfig) *RedisStore {
	timeout := cfg.Timeout()
	client := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		DialTimeout:  timeout,
		ReadTimeout:  timeout,
		WriteTimeout: timeout,
	})
	return NewRedisStoreWithClient(client, cfg.TTL())
}

// NewRedisStoreWithClient создаёт хранилище поверх готового клиента Redis.
// Используется в тестах (miniredis) и при переиспользовании существующего соединения.
func NewRedisStoreWithClient(client *redis.Client, ttl time.Duration) *RedisStore {
	return &RedisStore{client: client, ttl: ttl}
}

// statusKey возвращает ключ Redis для задачи.
func statusKey(taskID string) string {
	return statusKeyPrefix + taskID
}

// Set сохраняет состояние задачи в Redis с TTL из конфигурации.
func (s *RedisStore) Set(ctx context.Context, taskID string, task Task) error {
	entry := redisTask{Status: task.Status, Data: task.Data, Error: task.Error}
	// json.Marshal для структуры из строк ошибок не возвращает, но если это
	// когда-нибудь изменится, ошибка пойдёт по тому же пути, что и сбой Redis.
	payload, err := json.Marshal(entry)
	if err == nil {
		err = s.client.Set(ctx, statusKey(taskID), payload, s.ttl).Err()
	}
	if err != nil {
		log.Printf("store: set task %s: %v", taskID, err)
		return fmt.Errorf("set task %s: %w", taskID, err)
	}
	return nil
}

// Get возвращает состояние задачи из Redis.
// ok == false, если ключа нет (задача неизвестна или истёк TTL).
func (s *RedisStore) Get(ctx context.Context, taskID string) (Task, bool, error) {
	raw, err := s.client.Get(ctx, statusKey(taskID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return Task{}, false, nil
	}
	if err != nil {
		log.Printf("store: get task %s: %v", taskID, err)
		return Task{}, false, fmt.Errorf("get task %s: %w", taskID, err)
	}

	var entry redisTask
	if err := json.Unmarshal(raw, &entry); err != nil {
		log.Printf("store: unmarshal task %s: %v", taskID, err)
		return Task{}, false, fmt.Errorf("unmarshal task %s: %w", taskID, err)
	}

	return Task{Status: entry.Status, Data: entry.Data, Error: entry.Error}, true, nil
}

// Ping проверяет доступность Redis командой PING. Используется при старте API,
// чтобы не принимать запросы при недоступном хранилище статусов.
// Метод не входит в интерфейс TaskStore: он нужен только конкретной реализации.
func (s *RedisStore) Ping(ctx context.Context) error {
	if err := s.client.Ping(ctx).Err(); err != nil {
		log.Printf("store: ping redis: %v", err)
		return fmt.Errorf("ping redis: %w", err)
	}
	return nil
}

// Close закрывает соединение с Redis. Повторный вызов безопасен и возвращает
// тот же результат, что и первый.
func (s *RedisStore) Close() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.client.Close()
	})
	return s.closeErr
}
