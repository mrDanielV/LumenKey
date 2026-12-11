// Package server_test содержит тесты хендлеров пакета server.
package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"lumenkey/internal/config"
	"lumenkey/internal/producer"
	"lumenkey/internal/server"
	"lumenkey/internal/store"
	"lumenkey/internal/worker"
)

// testConfig — минимальный конфиг для тестов.
func testConfig() *config.Config {
	return &config.Config{
		Server: config.ServerConfig{Port: "8080", StaticDir: "web"},
		AI:     config.AIConfig{TimeoutSeconds: 1},
		Models: []config.ModelConfig{
			{Model: "deepseek-chat", BaseURL: "http://localhost"},
		},
		DefaultModel: "deepseek-chat",
	}
}

// newTestRouter собирает роутер с in-memory хранилищем и возвращает его вместе с хранилищем,
// чтобы тесты могли напрямую записывать статусы.
func newTestRouter(t *testing.T) (http.Handler, store.TaskStore) {
	t.Helper()

	st := store.NewMemoryStore()
	cfg := testConfig()
	w := worker.NewWorker(st, time.Second)
	prod := producer.NewProducer(w)
	router := server.NewRouter(st, prod, cfg)

	return router, st
}

// TestGenerate_Valid — валидный запрос возвращает 202 и непустой task_id.
func TestGenerate_Valid(t *testing.T) {
	router, _ := newTestRouter(t)

	body := `{"prompt":"hello","api_key":"test-key"}`
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("ожидали код 202, получили %d", rec.Code)
	}

	var resp struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("ожидали валидный JSON в ответе, получили ошибку: %v", err)
	}
	if resp.TaskID == "" {
		t.Errorf("ожидали непустой task_id, получили пустую строку")
	}
}

// TestGenerate_MissingAPIKey — запрос без api_key возвращает 400.
func TestGenerate_MissingAPIKey(t *testing.T) {
	router, _ := newTestRouter(t)

	body := `{"prompt":"hello"}`
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ожидали код 400, получили %d", rec.Code)
	}
}

// TestGenerate_MissingPrompt — запрос без prompt возвращает 400.
func TestGenerate_MissingPrompt(t *testing.T) {
	router, _ := newTestRouter(t)

	body := `{"api_key":"test-key"}`
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ожидали код 400, получили %d", rec.Code)
	}
}

// TestGenerate_InvalidJSON — битое тело возвращает 400.
func TestGenerate_InvalidJSON(t *testing.T) {
	router, _ := newTestRouter(t)

	body := `{invalid`
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ожидали код 400, получили %d", rec.Code)
	}
}

// TestStatus_NotFound — неизвестный task_id возвращает 404.
func TestStatus_NotFound(t *testing.T) {
	router, _ := newTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/api/status/nonexistent", nil)
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("ожидали код 404, получили %d", rec.Code)
	}
}

// TestStatus_Found — известный task_id возвращает 200 и {"status":"pending"}.
func TestStatus_Found(t *testing.T) {
	router, st := newTestRouter(t)

	st.SetStatus("test-id", "pending", "", "")

	req := httptest.NewRequest(http.MethodGet, "/api/status/test-id", nil)
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("ожидали код 200, получили %d", rec.Code)
	}

	var resp struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("ожидали валидный JSON в ответе, получили ошибку: %v", err)
	}
	if resp.Status != "pending" {
		t.Errorf("ожидали status=pending, получили %q", resp.Status)
	}
}
