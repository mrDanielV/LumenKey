// Package producer принимает задачи и передаёт их воркеру.
// На этапе 3 здесь появится публикация в Kafka.
package producer

import (
	"context"

	"lumenkey/internal/config"
	"lumenkey/internal/worker"
)

// Message — сообщение для публикации в Kafka (топик requests).
type Message struct {
	TaskID string `json:"task_id"`
	Prompt string `json:"prompt"`
	APIKey string `json:"api_key"`
}

// MessageProducer — интерфейс публикации сообщений в очередь.
// Реализация на Kafka появится на шаге 6.
type MessageProducer interface {
	// Publish публикует сообщение в очередь.
	Publish(ctx context.Context, msg Message) error
	// Close освобождает ресурсы продюсера.
	Close() error
}

// Producer запускает обработку задач через воркер.
type Producer struct {
	worker *worker.Worker
}

// NewProducer создаёт Producer для переданного воркера.
func NewProducer(w *worker.Worker) *Producer {
	return &Producer{worker: w}
}

// Submit запускает асинхронную обработку задачи.
func (p *Producer) Submit(taskID, prompt, apiKey string, modelCfg *config.ModelConfig) {
	go p.worker.Process(taskID, prompt, apiKey, modelCfg.Model, modelCfg.BaseURL)
}
