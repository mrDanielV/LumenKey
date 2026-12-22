// Package server_test содержит тесты хендлеров пакета server.
package server_test

import (
	"context"
	"encoding/json"
	"errors"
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

// failingStore — хранилище-заглушка, любая операция которого возвращает ошибку.
type failingStore struct{}

// Set всегда возвращает ошибку.
func (failingStore) Set(context.Context, string, store.Task) error {
	return errors.New("store is down")
}

// Get всегда возвращает ошибку.
func (failingStore) Get(context.Context, string) (store.Task, bool, error) {
	return store.Task{}, false, errors.New("store is down")
}

// Close ничего не делает.
func (failingStore) Close() error { return nil }

// newTestRouterWithStore собирает роутер с переданным хранилищем.
func newTestRouterWithStore(st store.TaskStore) http.Handler {
	cfg := testConfig()
	w := worker.NewWorker(st, time.Second, time.Second)
	prod := producer.NewProducer(w)
	return server.NewRouter(st, prod, cfg)
}

// newTestRouter собирает роутер с in-memory хранилищем и возвращает его вместе с хранилищем,
// чтобы тесты могли напрямую записывать состояния задач.
func newTestRouter(t *testing.T) (http.Handler, store.TaskStore) {
	t.Helper()

	st := store.NewMemoryStore()
	return newTestRouterWithStore(st), st
}

// getStatus выполняет GET /api/status/{task_id} через роутер.
func getStatus(router http.Handler, taskID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/api/status/"+taskID, nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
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

	if err := st.Set(context.Background(), "test-id", store.Task{Status: "pending"}); err != nil {
		t.Fatalf("не удалось записать состояние задачи: %v", err)
	}

	rec := getStatus(router, "test-id")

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

// TestStatus_DoneData — при status="done" в ответе есть data и отсутствует error.
func TestStatus_DoneData(t *testing.T) {
	router, st := newTestRouter(t)

	const answer = "готовый ответ"
	task := store.Task{Status: "done", Data: answer}
	if err := st.Set(context.Background(), "test-id", task); err != nil {
		t.Fatalf("не удалось записать состояние задачи: %v", err)
	}

	rec := getStatus(router, "test-id")

	if rec.Code != http.StatusOK {
		t.Fatalf("ожидали код 200, получили %d", rec.Code)
	}

	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("ожидали валидный JSON в ответе, получили ошибку: %v", err)
	}
	if raw["status"] != "done" {
		t.Errorf("ожидали status=done, получили %v", raw["status"])
	}
	if raw["data"] != answer {
		t.Errorf("ожидали data=%q, получили %v", answer, raw["data"])
	}
	if _, has := raw["error"]; has {
		t.Errorf("ожидали отсутствие поля error при status=done, получили %v", raw["error"])
	}
}

// TestStatus_ErrorField — при status="error" в ответе есть error и отсутствует data.
func TestStatus_ErrorField(t *testing.T) {
	router, st := newTestRouter(t)

	// Data задан намеренно: при status="error" он не должен попасть в ответ.
	task := store.Task{Status: "error", Data: "устаревший ответ", Error: "DeepSeek API error: 401"}
	if err := st.Set(context.Background(), "test-id", task); err != nil {
		t.Fatalf("не удалось записать состояние задачи: %v", err)
	}

	rec := getStatus(router, "test-id")

	if rec.Code != http.StatusOK {
		t.Fatalf("ожидали код 200, получили %d", rec.Code)
	}

	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("ожидали валидный JSON в ответе, получили ошибку: %v", err)
	}
	if raw["status"] != "error" {
		t.Errorf("ожидали status=error, получили %v", raw["status"])
	}
	if raw["error"] != "DeepSeek API error: 401" {
		t.Errorf("ожидали error=%q, получили %v", "DeepSeek API error: 401", raw["error"])
	}
	if _, has := raw["data"]; has {
		t.Errorf("ожидали отсутствие поля data при status=error, получили %v", raw["data"])
	}
}

// TestGenerate_StoreSetError — ошибка хранилища при записи pending даёт 500.
func TestGenerate_StoreSetError(t *testing.T) {
	router := newTestRouterWithStore(failingStore{})

	body := `{"prompt":"hello","api_key":"test-key"}`
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("ожидали код 500, получили %d", rec.Code)
	}
}

// TestStatus_StoreGetError — ошибка хранилища при чтении статуса даёт 500.
func TestStatus_StoreGetError(t *testing.T) {
	router := newTestRouterWithStore(failingStore{})

	rec := getStatus(router, "test-id")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("ожидали код 500, получили %d", rec.Code)
	}
}
