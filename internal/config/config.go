// Package config загружает и предоставляет доступ к конфигурации приложения.
package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// Config — корневая структура конфигурации.
type Config struct {
	Server       ServerConfig  `json:"server"`
	AI           AIConfig      `json:"ai"`
	Models       []ModelConfig `json:"models"`
	DefaultModel string        `json:"default_model"`
}

// ServerConfig — настройки HTTP-сервера.
type ServerConfig struct {
	Port               string   `json:"port"`
	StaticDir          string   `json:"static_dir"`
	CORSAllowedOrigins []string `json:"cors_allowed_origins"`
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

	return &cfg, nil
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
