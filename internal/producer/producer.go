// Package producer принимает задачи и передаёт их воркеру.
// На этапе 3 здесь появится публикация в Kafka.
package producer

import (
	"lumenkey/internal/config"
	"lumenkey/internal/worker"
)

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
