// Package worker выполняет запросы к DeepSeek API и обновляет статус задач.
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

// Worker обрабатывает задачи: вызывает DeepSeek API и пишет результат в хранилище.
type Worker struct {
	store      store.TaskStore
	httpClient *http.Client
	timeout    time.Duration
}

// NewWorker создаёт Worker с HTTP-клиентом и таймаутом по умолчанию.
func NewWorker(store store.TaskStore, timeout time.Duration) *Worker {
	return &Worker{
		store:      store,
		httpClient: &http.Client{Timeout: timeout},
		timeout:    timeout,
	}
}

// chatRequest — тело запроса к DeepSeek API.
type chatRequest struct {
	Model    string        `json:"model"`
	Messages []chatMessage `json:"messages"`
}

// chatMessage — одно сообщение диалога.
type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// chatResponse — тело ответа DeepSeek API (используемые поля).
type chatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

// Process отправляет prompt в DeepSeek API и обновляет статус задачи.
// apiKey никогда не логируется и не сохраняется.
func (w *Worker) Process(taskID, prompt, apiKey, model, baseURL string) {
	ctx, cancel := context.WithTimeout(context.Background(), w.timeout)
	defer cancel()

	reqBody := chatRequest{
		Model:    model,
		Messages: []chatMessage{{Role: "user", Content: prompt}},
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		log.Printf("worker %s: marshal request: %v", taskID, err)
		w.setError(ctx, taskID, "failed to build request")
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL, bytes.NewReader(bodyBytes))
	if err != nil {
		log.Printf("worker %s: build request: %v", taskID, err)
		w.setError(ctx, taskID, "failed to build request")
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		log.Printf("worker %s: request failed: %v", taskID, err)
		w.setError(ctx, taskID, err.Error())
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		log.Printf("worker %s: DeepSeek API returned status %d", taskID, resp.StatusCode)
		w.setError(ctx, taskID, fmt.Sprintf("DeepSeek API error: %d", resp.StatusCode))
		return
	}

	var parsed chatResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		log.Printf("worker %s: decode response: %v", taskID, err)
		w.setError(ctx, taskID, "failed to parse DeepSeek response")
		return
	}
	if len(parsed.Choices) == 0 {
		log.Printf("worker %s: empty choices in response", taskID)
		w.setError(ctx, taskID, "failed to parse DeepSeek response")
		return
	}

	task := store.Task{Status: "done", Data: parsed.Choices[0].Message.Content}
	if err := w.store.Set(ctx, taskID, task); err != nil {
		log.Printf("worker %s: save done status: %v", taskID, err)
	}
}

// setError сохраняет статус error с текстом ошибки в хранилище.
func (w *Worker) setError(ctx context.Context, taskID, errMsg string) {
	task := store.Task{Status: "error", Error: errMsg}
	if err := w.store.Set(ctx, taskID, task); err != nil {
		log.Printf("worker %s: save error status: %v", taskID, err)
	}
}
