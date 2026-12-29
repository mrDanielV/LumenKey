// Package config_test содержит тесты для пакета config.
package config_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"lumenkey/internal/config"
)

// validKafkaJSON — валидная секция kafka.
const validKafkaJSON = `{
    "bootstrap_servers": ["kafka:29092"],
    "topic": "requests",
    "partitions": 3,
    "replication_factor": 1,
    "group_id": "workers",
    "write_timeout_seconds": 3,
    "retention_ms": 3600000,
    "retention_bytes": 1073741824
  }`

// validRedisJSON — валидная секция redis.
const validRedisJSON = `{
    "addr": "redis:6379",
    "ttl_seconds": 3600,
    "timeout_seconds": 3,
    "write_timeout_seconds": 5
  }`

// buildConfigJSON собирает JSON конфига с подставленными секциями kafka и redis.
func buildConfigJSON(kafka, redis string) string {
	return `{
  "server": {
    "port": "8080",
    "static_dir": "web"
  },
  "ai": {
    "timeout_seconds": 30
  },
  "models": [
    {
      "model": "deepseek-chat",
      "base_url": "https://api.deepseek.com/chat/completions"
    },
    {
      "model": "deepseek-coder",
      "base_url": "https://api.deepseek.com/chat/completions"
    }
  ],
  "default_model": "deepseek-chat",
  "kafka": ` + kafka + `,
  "redis": ` + redis + `
}`
}

// validConfigJSON — валидный конфиг для тестов.
var validConfigJSON = buildConfigJSON(validKafkaJSON, validRedisJSON)

// configWithoutKafkaJSON — конфиг без секции kafka.
const configWithoutKafkaJSON = `{
  "server": {
    "port": "8080",
    "static_dir": "web"
  },
  "ai": {
    "timeout_seconds": 30
  },
  "models": [
    {
      "model": "deepseek-chat",
      "base_url": "https://api.deepseek.com/chat/completions"
    }
  ],
  "default_model": "deepseek-chat",
  "redis": ` + validRedisJSON + `
}`

// configWithoutRedisJSON — конфиг без секции redis.
const configWithoutRedisJSON = `{
  "server": {
    "port": "8080",
    "static_dir": "web"
  },
  "ai": {
    "timeout_seconds": 30
  },
  "models": [
    {
      "model": "deepseek-chat",
      "base_url": "https://api.deepseek.com/chat/completions"
    }
  ],
  "default_model": "deepseek-chat",
  "kafka": ` + validKafkaJSON + `
}`

// writeTempConfig пишет содержимое во временный файл и возвращает его путь.
func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("не удалось записать временный конфиг: %v", err)
	}
	return path
}

// TestLoad_Valid — загрузка валидного конфига и проверка ключевых полей.
func TestLoad_Valid(t *testing.T) {
	path := writeTempConfig(t, validConfigJSON)

	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке валидного конфига, получили %v", err)
	}

	if cfg.Server.Port != "8080" {
		t.Errorf("ожидали Server.Port=8080, получили %q", cfg.Server.Port)
	}
	if cfg.AI.TimeoutSeconds != 30 {
		t.Errorf("ожидали AI.TimeoutSeconds=30, получили %d", cfg.AI.TimeoutSeconds)
	}
	if cfg.DefaultModel != "deepseek-chat" {
		t.Errorf("ожидали DefaultModel=deepseek-chat, получили %q", cfg.DefaultModel)
	}
	if len(cfg.Kafka.BootstrapServers) != 1 || cfg.Kafka.BootstrapServers[0] != "kafka:29092" {
		t.Errorf("ожидали Kafka.BootstrapServers=[kafka:29092], получили %v", cfg.Kafka.BootstrapServers)
	}
	if cfg.Redis.Addr != "redis:6379" {
		t.Errorf("ожидали Redis.Addr=redis:6379, получили %q", cfg.Redis.Addr)
	}
}

// TestLoad_FileNotFound — отсутствующий файл конфига приводит к ошибке.
func TestLoad_FileNotFound(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent.json")

	_, err := config.Load(path)
	if err == nil {
		t.Fatalf("ожидали ошибку для отсутствующего файла конфига, получили nil")
	}
}

// TestLoad_InvalidJSON — битый JSON должен приводить к ошибке.
func TestLoad_InvalidJSON(t *testing.T) {
	path := writeTempConfig(t, `{invalid`)

	_, err := config.Load(path)
	if err == nil {
		t.Fatalf("ожидали ошибку при загрузке битого JSON, получили nil")
	}
}

// TestGetModel_Found — поиск существующей модели.
func TestGetModel_Found(t *testing.T) {
	path := writeTempConfig(t, validConfigJSON)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}

	model, err := cfg.GetModel("deepseek-chat")
	if err != nil {
		t.Fatalf("ожидали найти модель deepseek-chat, получили ошибку %v", err)
	}

	const wantBaseURL = "https://api.deepseek.com/chat/completions"
	if model.BaseURL != wantBaseURL {
		t.Errorf("ожидали BaseURL=%q, получили %q", wantBaseURL, model.BaseURL)
	}
}

// TestGetModel_NotFound — поиск несуществующей модели возвращает ошибку.
func TestGetModel_NotFound(t *testing.T) {
	path := writeTempConfig(t, validConfigJSON)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}

	_, err = cfg.GetModel("nonexistent")
	if err == nil {
		t.Fatalf("ожидали ошибку для несуществующей модели, получили nil")
	}
}

// TestGetDefaultModel — возвращает модель, указанную в default_model.
func TestGetDefaultModel(t *testing.T) {
	path := writeTempConfig(t, validConfigJSON)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}

	model, err := cfg.GetDefaultModel()
	if err != nil {
		t.Fatalf("ожидали получить дефолтную модель, получили ошибку %v", err)
	}
	if model.Model != cfg.DefaultModel {
		t.Errorf("ожидали модель по умолчанию %q, получили %q", cfg.DefaultModel, model.Model)
	}
}

// TestGetKafka — возвращает секцию kafka из загруженного конфига.
func TestGetKafka(t *testing.T) {
	path := writeTempConfig(t, validConfigJSON)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}

	kafka := cfg.GetKafka()
	if len(kafka.BootstrapServers) != 1 || kafka.BootstrapServers[0] != "kafka:29092" {
		t.Errorf("ожидали BootstrapServers=[kafka:29092], получили %v", kafka.BootstrapServers)
	}
	if kafka.Topic != "requests" {
		t.Errorf("ожидали Topic=requests, получили %q", kafka.Topic)
	}
	if kafka.Partitions != 3 {
		t.Errorf("ожидали Partitions=3, получили %d", kafka.Partitions)
	}
	if kafka.ReplicationFactor != 1 {
		t.Errorf("ожидали ReplicationFactor=1, получили %d", kafka.ReplicationFactor)
	}
	if kafka.GroupID != "workers" {
		t.Errorf("ожидали GroupID=workers, получили %q", kafka.GroupID)
	}
	if kafka.WTSeconds != 3 {
		t.Errorf("ожидали WTSeconds=3, получили %d", kafka.WTSeconds)
	}
	if kafka.RetentionMs != 3600000 {
		t.Errorf("ожидали RetentionMs=3600000, получили %d", kafka.RetentionMs)
	}
	if kafka.RetentionBytes != 1073741824 {
		t.Errorf("ожидали RetentionBytes=1073741824, получили %d", kafka.RetentionBytes)
	}
}

// TestKafkaConfig_WriteTimeout — WTSeconds переводится в time.Duration.
func TestKafkaConfig_WriteTimeout(t *testing.T) {
	kafka := config.KafkaConfig{WTSeconds: 3}

	const want = 3 * time.Second
	if got := kafka.WriteTimeout(); got != want {
		t.Errorf("ожидали WriteTimeout()=%v, получили %v", want, got)
	}
}

// TestGetRedis — возвращает секцию redis из загруженного конфига.
func TestGetRedis(t *testing.T) {
	path := writeTempConfig(t, validConfigJSON)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}

	redis := cfg.GetRedis()
	if redis.Addr != "redis:6379" {
		t.Errorf("ожидали Addr=redis:6379, получили %q", redis.Addr)
	}
	if redis.TTLSeconds != 3600 {
		t.Errorf("ожидали TTLSeconds=3600, получили %d", redis.TTLSeconds)
	}
	if redis.TSeconds != 3 {
		t.Errorf("ожидали TSeconds=3, получили %d", redis.TSeconds)
	}
	if redis.WTSeconds != 5 {
		t.Errorf("ожидали WTSeconds=5, получили %d", redis.WTSeconds)
	}
}

// TestRedisConfig_TTL — TTLSeconds переводится в time.Duration.
func TestRedisConfig_TTL(t *testing.T) {
	redis := config.RedisConfig{Addr: "redis:6379", TTLSeconds: 42}

	const want = 42 * time.Second
	if got := redis.TTL(); got != want {
		t.Errorf("ожидали TTL()=%v, получили %v", want, got)
	}
}

// TestRedisConfig_Timeout — TSeconds переводится в time.Duration.
func TestRedisConfig_Timeout(t *testing.T) {
	redis := config.RedisConfig{Addr: "redis:6379", TSeconds: 3}

	const want = 3 * time.Second
	if got := redis.Timeout(); got != want {
		t.Errorf("ожидали Timeout()=%v, получили %v", want, got)
	}
}

// TestRedisConfig_WriteTimeout — WTSeconds переводится в time.Duration.
func TestRedisConfig_WriteTimeout(t *testing.T) {
	redis := config.RedisConfig{Addr: "redis:6379", WTSeconds: 5}

	const want = 5 * time.Second
	if got := redis.WriteTimeout(); got != want {
		t.Errorf("ожидали WriteTimeout()=%v, получили %v", want, got)
	}
}

// TestLoad_MissingSections — отсутствие секций kafka/redis приводит к ошибке.
func TestLoad_MissingSections(t *testing.T) {
	tests := []struct {
		name    string
		content string
	}{
		{name: "нет секции kafka", content: configWithoutKafkaJSON},
		{name: "нет секции redis", content: configWithoutRedisJSON},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempConfig(t, tt.content)

			_, err := config.Load(path)
			if err == nil {
				t.Fatalf("ожидали ошибку при отсутствии обязательной секции, получили nil")
			}
		})
	}
}

// TestLoad_InvalidKafka — некорректная секция kafka приводит к ошибке.
func TestLoad_InvalidKafka(t *testing.T) {
	tests := []struct {
		name  string
		kafka string
	}{
		{
			name:  "пустой bootstrap_servers",
			kafka: `{"bootstrap_servers": [], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "пустой элемент bootstrap_servers",
			kafka: `{"bootstrap_servers": ["kafka:29092", ""], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "пустой topic",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "пустой group_id",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "partitions = 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 0, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "partitions < 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": -1, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "replication_factor = 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 0, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "replication_factor < 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": -2, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "write_timeout_seconds = 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 0, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "write_timeout_seconds < 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": -3, "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "write_timeout_seconds отсутствует",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "retention_ms": 3600000, "retention_bytes": 1073741824}`,
		},
		{
			name:  "retention_ms = 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 0, "retention_bytes": 1073741824}`,
		},
		{
			name:  "retention_ms < 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": -1, "retention_bytes": 1073741824}`,
		},
		{
			name:  "retention_ms отсутствует",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_bytes": 1073741824}`,
		},
		{
			name:  "retention_bytes = 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": 0}`,
		},
		{
			name:  "retention_bytes < 0",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000, "retention_bytes": -1024}`,
		},
		{
			name:  "retention_bytes отсутствует",
			kafka: `{"bootstrap_servers": ["kafka:29092"], "topic": "requests", "partitions": 3, "replication_factor": 1, "group_id": "workers", "write_timeout_seconds": 3, "retention_ms": 3600000}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempConfig(t, buildConfigJSON(tt.kafka, validRedisJSON))

			_, err := config.Load(path)
			if err == nil {
				t.Fatalf("ожидали ошибку для некорректной секции kafka, получили nil")
			}
		})
	}
}

// TestLoad_InvalidRedis — некорректная секция redis приводит к ошибке.
func TestLoad_InvalidRedis(t *testing.T) {
	tests := []struct {
		name  string
		redis string
	}{
		{
			name:  "пустой addr",
			redis: `{"addr": "", "ttl_seconds": 3600}`,
		},
		{
			name:  "ttl_seconds = 0",
			redis: `{"addr": "redis:6379", "ttl_seconds": 0}`,
		},
		{
			name:  "ttl_seconds < 0",
			redis: `{"addr": "redis:6379", "ttl_seconds": -10}`,
		},
		{
			name:  "timeout_seconds = 0",
			redis: `{"addr": "redis:6379", "ttl_seconds": 3600, "timeout_seconds": 0, "write_timeout_seconds": 5}`,
		},
		{
			name:  "timeout_seconds < 0",
			redis: `{"addr": "redis:6379", "ttl_seconds": 3600, "timeout_seconds": -1, "write_timeout_seconds": 5}`,
		},
		{
			name:  "write_timeout_seconds = 0",
			redis: `{"addr": "redis:6379", "ttl_seconds": 3600, "timeout_seconds": 3, "write_timeout_seconds": 0}`,
		},
		{
			name:  "write_timeout_seconds < 0",
			redis: `{"addr": "redis:6379", "ttl_seconds": 3600, "timeout_seconds": 3, "write_timeout_seconds": -5}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempConfig(t, buildConfigJSON(validKafkaJSON, tt.redis))

			_, err := config.Load(path)
			if err == nil {
				t.Fatalf("ожидали ошибку для некорректной секции redis, получили nil")
			}
		})
	}
}

// validPostgresJSON — валидная секция postgres.
const validPostgresJSON = `{
    "host": "postgres",
    "port": 5432,
    "db": "lumenkey",
    "sslmode": "disable"
  }`

// buildConfigWithPostgresJSON собирает валидный конфиг с подставленной секцией postgres.
func buildConfigWithPostgresJSON(postgres string) string {
	return `{
  "server": {
    "port": "8080",
    "static_dir": "web"
  },
  "ai": {
    "timeout_seconds": 30
  },
  "models": [
    {
      "model": "deepseek-chat",
      "base_url": "https://api.deepseek.com/chat/completions"
    }
  ],
  "default_model": "deepseek-chat",
  "kafka": ` + validKafkaJSON + `,
  "redis": ` + validRedisJSON + `,
  "postgres": ` + postgres + `
}`
}

// TestLoad_PostgresOptional — секция postgres опциональна: без неё конфиг грузится
// (api и worker PostgreSQL не используют).
func TestLoad_PostgresOptional(t *testing.T) {
	path := writeTempConfig(t, validConfigJSON)

	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки без секции postgres, получили %v", err)
	}

	postgres := cfg.GetPostgres()
	if postgres.IsSet() {
		t.Errorf("ожидали IsSet()=false без секции postgres, получили true (%+v)", postgres)
	}
	if postgres.Host != "" || postgres.Port != 0 || postgres.DB != "" {
		t.Errorf("ожидали пустую секцию postgres, получили %+v", postgres)
	}
}

// TestGetPostgres — возвращает секцию postgres из загруженного конфига.
func TestGetPostgres(t *testing.T) {
	path := writeTempConfig(t, buildConfigWithPostgresJSON(validPostgresJSON))

	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}

	postgres := cfg.GetPostgres()
	if postgres.Host != "postgres" {
		t.Errorf("ожидали Host=postgres, получили %q", postgres.Host)
	}
	if postgres.Port != 5432 {
		t.Errorf("ожидали Port=5432, получили %d", postgres.Port)
	}
	if postgres.DB != "lumenkey" {
		t.Errorf("ожидали DB=lumenkey, получили %q", postgres.DB)
	}
	if postgres.SSLMode != "disable" {
		t.Errorf("ожидали SSLMode=disable, получили %q", postgres.SSLMode)
	}
	if !postgres.IsSet() {
		t.Errorf("ожидали IsSet()=true для заданной секции postgres")
	}
}

// TestPostgresConfig_IsSet — IsSet ложен только для полностью пустой секции.
func TestPostgresConfig_IsSet(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.PostgresConfig
		want bool
	}{
		{name: "пустая секция", cfg: config.PostgresConfig{}, want: false},
		{name: "только host", cfg: config.PostgresConfig{Host: "postgres"}, want: true},
		{name: "только port", cfg: config.PostgresConfig{Port: 5432}, want: true},
		{name: "только db", cfg: config.PostgresConfig{DB: "lumenkey"}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.cfg.IsSet(); got != tt.want {
				t.Errorf("ожидали IsSet()=%v, получили %v", tt.want, got)
			}
		})
	}
}

// TestLoad_InvalidPostgres — частично заданная или некорректная секция postgres
// приводит к ошибке.
func TestLoad_InvalidPostgres(t *testing.T) {
	tests := []struct {
		name     string
		postgres string
	}{
		{
			name:     "пустой host",
			postgres: `{"host": "", "port": 5432, "db": "lumenkey"}`,
		},
		{
			name:     "port = 0",
			postgres: `{"host": "postgres", "port": 0, "db": "lumenkey"}`,
		},
		{
			name:     "port < 0",
			postgres: `{"host": "postgres", "port": -5432, "db": "lumenkey"}`,
		},
		{
			name:     "port > 65535",
			postgres: `{"host": "postgres", "port": 70000, "db": "lumenkey"}`,
		},
		{
			name:     "пустой db",
			postgres: `{"host": "postgres", "port": 5432, "db": ""}`,
		},
		{
			name:     "задан только port (host и db отсутствуют)",
			postgres: `{"port": 5432}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeTempConfig(t, buildConfigWithPostgresJSON(tt.postgres))

			_, err := config.Load(path)
			if err == nil {
				t.Fatalf("ожидали ошибку для некорректной секции postgres, получили nil")
			}
		})
	}
}

// TestLoad_CookieSecure — server.cookie_secure читается из конфига (по умолчанию false).
func TestLoad_CookieSecure(t *testing.T) {
	path := writeTempConfig(t, `{
  "server": {
    "port": "8080",
    "static_dir": "web",
    "cookie_secure": true
  },
  "ai": {
    "timeout_seconds": 30
  },
  "models": [],
  "default_model": "deepseek-chat",
  "kafka": `+validKafkaJSON+`,
  "redis": `+validRedisJSON+`
}`)

	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}
	if !cfg.GetServer().CookieSecure {
		t.Errorf("ожидали Server.CookieSecure=true, получили false")
	}

	defaultPath := writeTempConfig(t, validConfigJSON)
	defaultCfg, err := config.Load(defaultPath)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при загрузке конфига, получили %v", err)
	}
	if defaultCfg.GetServer().CookieSecure {
		t.Errorf("ожидали Server.CookieSecure=false по умолчанию, получили true")
	}
}

