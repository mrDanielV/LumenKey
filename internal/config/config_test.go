// Package config_test содержит тесты для пакета config.
package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"lumenkey/internal/config"
)

// validConfigJSON — валидный конфиг для тестов.
const validConfigJSON = `{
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
  "default_model": "deepseek-chat"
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
