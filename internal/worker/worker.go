// Package worker выполняет запросы к внешнему AI API и обновляет статус задач.
package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"lumenkey/internal/store"
)

// Worker обрабатывает задачи: вызывает AI API и пишет результат в хранилище.
type Worker struct {
	store      store.TaskStore
	httpClient *http.Client
	timeout    time.Duration
	// storeWriteTimeout — таймаут записи статуса в хранилище
	// (redis.write_timeout_seconds). Не зависит от таймаута AI API.
	storeWriteTimeout time.Duration
}

// NewWorker создаёт Worker с HTTP-клиентом и таймаутом по умолчанию.
// storeWriteTimeout — таймаут записи статуса задачи в хранилище (redis.write_timeout_seconds).
func NewWorker(store store.TaskStore, timeout, storeWriteTimeout time.Duration) *Worker {
	return &Worker{
		store:             store,
		httpClient:        &http.Client{Timeout: timeout},
		timeout:           timeout,
		storeWriteTimeout: storeWriteTimeout,
	}
}

// chatRequest — тело запроса к AI API (OpenAI-совместимый формат).
type chatRequest struct {
	Model    string        `json:"model"`
	Messages []chatMessage `json:"messages"`
}

// chatMessage — одно сообщение диалога.
type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// chatResponse — тело ответа AI API (используемые поля).
type chatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

// Process отправляет prompt во внешний AI API и обновляет статус задачи.
// apiKey никогда не логируется и не сохраняется.
// Ошибки AI API — штатный исход обработки (статус error) и ошибкой вызова не
// считаются; возвращается только сбой записи статуса в хранилище, чтобы консюмер
// Kafka не коммитил сообщение и задача была обработана повторно (at-least-once).
func (w *Worker) Process(taskID, prompt, apiKey, model, baseURL string) error {
	ctx, cancel := context.WithTimeout(context.Background(), w.timeout)
	defer cancel()

	reqBody := chatRequest{
		Model:    model,
		Messages: []chatMessage{{Role: "user", Content: prompt}},
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		log.Printf("worker %s: marshal request: %v", taskID, err)
		return w.setError(ctx, taskID, "failed to build request")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL, bytes.NewReader(bodyBytes))
	if err != nil {
		log.Printf("worker %s: build request: %v", taskID, err)
		return w.setError(ctx, taskID, "failed to build request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		log.Printf("worker %s: request failed: %v", taskID, err)
		return w.setError(ctx, taskID, err.Error())
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("worker %s: DeepSeek API returned status %d", taskID, resp.StatusCode)
		return w.setError(ctx, taskID, fmt.Sprintf("DeepSeek API error: %d", resp.StatusCode))
	}

	var parsed chatResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		log.Printf("worker %s: decode response: %v", taskID, err)
		return w.setError(ctx, taskID, "failed to parse DeepSeek response")
	}
	if len(parsed.Choices) == 0 {
		log.Printf("worker %s: empty choices in response", taskID)
		return w.setError(ctx, taskID, "failed to parse DeepSeek response")
	}

	return w.setStatus(ctx, taskID, store.Task{Status: "done", Data: parsed.Choices[0].Message.Content})
}

// setStatus сохраняет состояние задачи в хранилище.
// Контекст отвязывается от отмены и дедлайна ctx (context.WithoutCancel) и получает
// собственный таймаут записи (redis.write_timeout_seconds): финальная запись статуса
// должна пройти даже тогда, когда запрос к AI API уже прерван по таймауту.
// Возвращает ошибку записи, чтобы вызывающий (консюмер) мог не коммитить сообщение.
func (w *Worker) setStatus(ctx context.Context, taskID string, task store.Task) error {
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.storeWriteTimeout)
	defer cancel()

	if err := w.store.Set(storeCtx, taskID, task); err != nil {
		log.Printf("worker %s: save %s status: %v", taskID, task.Status, err)
		return fmt.Errorf("save %s status: %w", task.Status, err)
	}
	return nil
}

// setError сохраняет статус error с текстом ошибки в хранилище.
func (w *Worker) setError(ctx context.Context, taskID, errMsg string) error {
	return w.setStatus(ctx, taskID, store.Task{Status: "error", Error: errMsg})
}
