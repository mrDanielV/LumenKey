// Package config загружает и предоставляет доступ к конфигурации приложения.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Config — корневая структура конфигурации.
type Config struct {
	Server       ServerConfig   `json:"server"`
	AI           AIConfig       `json:"ai"`
	Models       []ModelConfig  `json:"models"`
	DefaultModel string         `json:"default_model"`
	Kafka        KafkaConfig    `json:"kafka"`
	Redis        RedisConfig    `json:"redis"`
	Postgres     PostgresConfig `json:"postgres"`
}

// ServerConfig — настройки HTTP-сервера.
type ServerConfig struct {
	Port               string   `json:"port"`
	StaticDir          string   `json:"static_dir"`
	CORSAllowedOrigins []string `json:"cors_allowed_origins"`
	// CookieSecure — флаг Secure у cookie session_id: false в dev (Vite, http),
	// true в prod (Nginx, https). Задаётся конфигом.
	CookieSecure bool `json:"cookie_secure"`
}

// AIConfig — настройки взаимодействия с AI.
type AIConfig struct {
	TimeoutSeconds int `json:"timeout_seconds"`
}

// ModelConfig — описание модели (имя и endpoint).
type ModelConfig struct {
	Model   string `json:"model"`
	BaseURL string `json:"base_url"`
}

// KafkaConfig — настройки брокера Kafka (приём запросов).
type KafkaConfig struct {
	BootstrapServers  []string `json:"bootstrap_servers"`
	Topic             string   `json:"topic"`
	Partitions        int      `json:"partitions"`
	ReplicationFactor int      `json:"replication_factor"`
	GroupID           string   `json:"group_id"`
	WTSeconds         int      `json:"write_timeout_seconds"` // таймаут записи сообщения продюсером (сколько ждём ack от брокера)

	// RetentionMs — время хранения сообщений в топике (retention.ms), миллисекунды.
	// Применяется kafka-init (docker-compose); синхронно с redis.ttl_seconds (1 час).
	RetentionMs int64 `json:"retention_ms"`
	// RetentionBytes — предельный размер партиции топика (retention.bytes), байты.
	// Применяется kafka-init (docker-compose).
	RetentionBytes int64 `json:"retention_bytes"`
}

// RedisConfig — настройки Redis (статусы задач, кэш, стриминг).
type RedisConfig struct {
	Addr       string `json:"addr"`
	TTLSeconds int    `json:"ttl_seconds"`
	TSeconds   int    `json:"timeout_seconds"`
	WTSeconds  int    `json:"write_timeout_seconds"`
}

// TTL возвращает время жизни записей в Redis как time.Duration.
func (r RedisConfig) TTL() time.Duration {
	return time.Duration(r.TTLSeconds) * time.Second
}

// Timeout возвращает таймаут сетевых операций с Redis (dial/read/write) как time.Duration.
func (r RedisConfig) Timeout() time.Duration {
	return time.Duration(r.TSeconds) * time.Second
}

// WriteTimeout возвращает таймаут записи статуса задачи в Redis как time.Duration.
func (r RedisConfig) WriteTimeout() time.Duration {
	return time.Duration(r.WTSeconds) * time.Second
}

// WriteTimeout возвращает таймаут записи сообщения продюсером (сколько ждём ack от брокера).
func (k KafkaConfig) WriteTimeout() time.Duration {
	return time.Duration(k.WTSeconds) * time.Second
}

// PostgresConfig — настройки подключения к PostgreSQL (использует data-service).
// Секция опциональна: api и worker PostgreSQL не используют и без неё работают.
// Учётные данные в config.json не хранятся — только в env (POSTGRES_USER, POSTGRES_PASSWORD).
type PostgresConfig struct {
	Host    string `json:"host"`
	Port    int    `json:"port"`
	DB      string `json:"db"`
	SSLMode string `json:"sslmode"`
}

// IsSet сообщает, задана ли секция postgres в конфиге (заполнено хотя бы одно поле).
func (p PostgresConfig) IsSet() bool {
	return p.Host != "" || p.Port != 0 || p.DB != "" || p.SSLMode != ""
}

// validate проверяет секцию postgres, если она задана. Секция опциональна,
// поэтому отсутствие секции ошибкой не считается.
func (p PostgresConfig) validate() error {
	if !p.IsSet() {
		return nil
	}
	if p.Host == "" {
		return fmt.Errorf("postgres.host is empty")
	}
	if p.Port <= 0 || p.Port > 65535 {
		return fmt.Errorf("postgres.port must be in 1..65535, got %d", p.Port)
	}
	if p.DB == "" {
		return fmt.Errorf("postgres.db is empty")
	}
	return nil
}

// validate проверяет секцию kafka: обязательные поля и положительные числа.
func (k KafkaConfig) validate() error {
	if len(k.BootstrapServers) == 0 {
		return fmt.Errorf("kafka.bootstrap_servers is empty")
	}
	for i, s := range k.BootstrapServers {
		if s == "" {
			return fmt.Errorf("kafka.bootstrap_servers[%d] is empty", i)
		}
	}
	if k.Topic == "" {
		return fmt.Errorf("kafka.topic is empty")
	}
	if k.GroupID == "" {
		return fmt.Errorf("kafka.group_id is empty")
	}
	if k.Partitions <= 0 {
		return fmt.Errorf("kafka.partitions must be > 0, got %d", k.Partitions)
	}
	if k.ReplicationFactor <= 0 {
		return fmt.Errorf("kafka.replication_factor must be > 0, got %d", k.ReplicationFactor)
	}
	if k.WTSeconds <= 0 {
		return fmt.Errorf("kafka.write_timeout_seconds must be > 0, got %d", k.WTSeconds)
	}
	if k.RetentionMs <= 0 {
		return fmt.Errorf("kafka.retention_ms must be > 0, got %d", k.RetentionMs)
	}
	if k.RetentionBytes <= 0 {
		return fmt.Errorf("kafka.retention_bytes must be > 0, got %d", k.RetentionBytes)
	}
	return nil
}

// validate проверяет секцию redis: обязательные поля и положительные числа.
func (r RedisConfig) validate() error {
	if r.Addr == "" {
		return fmt.Errorf("redis.addr is empty")
	}
	if r.TTLSeconds <= 0 {
		return fmt.Errorf("redis.ttl_seconds must be > 0, got %d", r.TTLSeconds)
	}
	if r.TSeconds <= 0 {
		return fmt.Errorf("redis.timeout_seconds must be > 0, got %d", r.TSeconds)
	}
	if r.WTSeconds <= 0 {
		return fmt.Errorf("redis.write_timeout_seconds must be > 0, got %d", r.WTSeconds)
	}
	return nil
}

// Load читает JSON-конфиг по пути path и возвращает указатель на Config.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("validate config %q: %w", path, err)
	}

	return &cfg, nil
}

// validate проверяет обязательные секции и поля конфигурации.
func (c *Config) validate() error {
	if err := c.Kafka.validate(); err != nil {
		return err
	}
	if err := c.Redis.validate(); err != nil {
		return err
	}
	return c.Postgres.validate()
}

// GetServer возвращает настройки сервера.
func (c *Config) GetServer() ServerConfig {
	return c.Server
}

// GetModel возвращает модель по имени. Ошибка, если модель не найдена.
func (c *Config) GetModel(name string) (*ModelConfig, error) {
	for i := range c.Models {
		if c.Models[i].Model == name {
			return &c.Models[i], nil
		}
	}
	return nil, fmt.Errorf("model %q not found in config", name)
}

// GetDefaultModel возвращает модель, указанную в default_model.
func (c *Config) GetDefaultModel() (*ModelConfig, error) {
	if c.DefaultModel == "" {
		return nil, fmt.Errorf("default_model is not set in config")
	}
	return c.GetModel(c.DefaultModel)
}

// GetKafka возвращает настройки Kafka.
func (c *Config) GetKafka() KafkaConfig {
	return c.Kafka
}

// GetRedis возвращает настройки Redis.
func (c *Config) GetRedis() RedisConfig {
	return c.Redis
}

// GetPostgres возвращает настройки PostgreSQL (использует data-service).
// Секция опциональна: если её нет в config.json, вернётся пустая структура (IsSet() == false).
func (c *Config) GetPostgres() PostgresConfig {
	return c.Postgres
}
