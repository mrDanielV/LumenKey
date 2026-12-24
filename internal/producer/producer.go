// Package producer публикует сообщения с задачами в очередь (Kafka).
package producer

import "context"

// Message — сообщение для публикации в Kafka (топик requests).
type Message struct {
	TaskID string `json:"task_id"`
	Prompt string `json:"prompt"`
	APIKey string `json:"api_key"`
}

// MessageProducer — интерфейс публикации сообщений в очередь.
// Реализация — KafkaProducer (internal/producer/kafka.go).
type MessageProducer interface {
	// Publish публикует сообщение в очередь.
	Publish(ctx context.Context, msg Message) error
	// Close освобождает ресурсы продюсера.
	Close() error
}
