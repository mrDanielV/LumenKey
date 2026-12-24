// Package server содержит HTTP-роутер и хендлеры API.
package server

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/google/uuid"

	"lumenkey/internal/config"
	"lumenkey/internal/producer"
	"lumenkey/internal/store"
)

// NewRouter собирает HTTP-роутер с маршрутами API и раздачей статики.
// prod — публикатор сообщений в очередь (Kafka), st — хранилище статусов (Redis).
func NewRouter(st store.TaskStore, prod producer.MessageProducer, cfg *config.Config) http.Handler {
	r := chi.NewRouter()

	// CORS middleware — настраиваем из конфига.
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   cfg.GetServer().CORSAllowedOrigins,
		AllowedMethods:   []string{"GET", "POST", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Content-Type"},
		AllowCredentials: false,
		MaxAge:           300,
	}))

	r.Use(middleware.Logger)

	// API-маршруты объявлены раньше статики — они приоритетнее.
	r.Post("/api/generate", handleGenerate(st, prod, cfg))
	r.Get("/api/status/{task_id}", handleStatus(st))

	// Раздача статики из пути, указанного в конфиге; "/" отдаёт index.html.
	staticHandler := http.FileServer(http.Dir(cfg.GetServer().StaticDir))
	r.Handle("/*", staticHandler)

	return r
}

// generateRequest — тело запроса POST /api/generate.
type generateRequest struct {
	Prompt string `json:"prompt"`
	APIKey string `json:"api_key"`
}

// generateResponse — тело ответа 202 Accepted.
type generateResponse struct {
	TaskID string `json:"task_id"`
}

// handleGenerate обрабатывает POST /api/generate: принимает задачу, пишет
// статус pending в хранилище и публикует сообщение в очередь (Kafka).
func handleGenerate(st store.TaskStore, prod producer.MessageProducer, cfg *config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req generateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if req.APIKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "api_key is required"})
			return
		}
		if req.Prompt == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "prompt is required"})
			return
		}

		// Модель из конфига выбирает воркер, но API проверяет её наличие
		// заранее: иначе задача попала бы в очередь и не смогла быть обработана.
		if _, err := cfg.GetDefaultModel(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "default model is not configured"})
			return
		}

		// Сначала статус pending, затем публикация: воркер, получив сообщение,
		// обязан найти запись о задаче в хранилище.
		taskID := uuid.New().String()
		if err := st.Set(r.Context(), taskID, store.Task{Status: "pending"}); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to save task status"})
			return
		}

		// Публикация идёт с собственным таймаутом (kafka.write_timeout_seconds) и
		// без привязки к отмене запроса (context.WithoutCancel): задача уже принята
		// и pending записан, поэтому обрыв соединения клиентом не должен оставлять
		// её без сообщения в очереди.
		pubCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), cfg.GetKafka().WriteTimeout())
		defer cancel()

		msg := producer.Message{TaskID: taskID, Prompt: req.Prompt, APIKey: req.APIKey}
		if err := prod.Publish(pubCtx, msg); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to publish task"})
			return
		}

		writeJSON(w, http.StatusAccepted, generateResponse{TaskID: taskID})
	}
}

// statusResponse — тело ответа GET /api/status/{task_id}.
type statusResponse struct {
	Status string  `json:"status"`
	Data   *string `json:"data,omitempty"`
	Error  string  `json:"error,omitempty"`
}

// handleStatus обрабатывает GET /api/status/{task_id}.
func handleStatus(st store.TaskStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		taskID := chi.URLParam(r, "task_id")

		task, ok, err := st.Get(r.Context(), taskID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load task status"})
			return
		}
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
			return
		}

		// data — только для status="done", error — только для status="error".
		resp := statusResponse{Status: task.Status}
		if task.Status == "done" && task.Data != "" {
			resp.Data = &task.Data
		}
		if task.Status == "error" {
			resp.Error = task.Error
		}
		writeJSON(w, http.StatusOK, resp)
	}
}

// writeJSON сериализует payload в JSON и пишет ответ с указанным статусом.
func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}
