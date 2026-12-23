package producer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"

	"github.com/segmentio/kafka-go"

	"lumenkey/internal/config"
)

// messageWriter — минимальная часть kafka.Writer, нужная продюсеру:
// запись сообщений и закрытие. Выделена, чтобы в тестах подменять брокер моком.
type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// KafkaProducer — реализация MessageProducer поверх Kafka (segmentio/kafka-go).
// Публикует сообщения в топик из конфигурации; ключ сообщения — task_id,
// поэтому все сообщения одной задачи попадают в одну партицию.
type KafkaProducer struct {
	writer messageWriter

	// closeOnce делает Close идемпотентным: повторный вызов не трогает writer
	// и возвращает тот же результат, что и первый.
	closeOnce sync.Once
	closeErr  error
}

// KafkaProducer реализует MessageProducer.
var _ MessageProducer = (*KafkaProducer)(nil)

// NewKafkaProducer создаёт продюсера для топика cfg.Topic по адресам
// cfg.BootstrapServers. Соединение с брокером устанавливается лениво,
// при первой публикации.
func NewKafkaProducer(cfg config.KafkaConfig) *KafkaProducer {
	writer := &kafka.Writer{
		// Addr — список bootstrap-серверов брокера.
		Addr: kafka.TCP(cfg.BootstrapServers...),
		// Topic — топик, в который публикуются сообщения.
		Topic: cfg.Topic,
		// Hash — партиционирование по ключу сообщения (ключ = task_id):
		// сообщения одной задачи всегда идут в одну партицию.
		Balancer: &kafka.Hash{},
		// RequireAll — ждём подтверждения от всех реплик (надёжность важнее скорости).
		RequiredAcks: kafka.RequireAll,
		// WriteTimeout — сколько ждём ack от брокера.
		WriteTimeout: cfg.WriteTimeout(),
		// Async: false — Publish возвращает ошибку публикации синхронно,
		// чтобы хендлер мог отдать клиенту 5xx.
		Async: false,
		// Топик создаётся kafka-init из docker-compose, продюсер его не создаёт.
		AllowAutoTopicCreation: false,
	}
	return newKafkaProducerWithWriter(writer)
}

// newKafkaProducerWithWriter создаёт продюсера поверх готового writer'а.
// Используется в тестах для подмены Kafka моком.
func newKafkaProducerWithWriter(w messageWriter) *KafkaProducer {
	return &KafkaProducer{writer: w}
}

// Publish публикует сообщение в Kafka: Key = task_id, Value = JSON сообщения.
// Prompt и api_key не логируются — в лог попадает только ошибка и task_id.
func (p *KafkaProducer) Publish(ctx context.Context, msg Message) error {
	value, err := json.Marshal(msg)
	if err != nil {
		// json.Marshal для структуры из строк ошибок не возвращает, но путь
		// обработки ошибки оставлен, чтобы не потерять её при изменении Message.
		log.Printf("producer: marshal message for task %s: %v", msg.TaskID, err)
		return fmt.Errorf("marshal message for task %s: %w", msg.TaskID, err)
	}

	kafkaMsg := kafka.Message{
		Key:   []byte(msg.TaskID),
		Value: value,
	}
	if err := p.writer.WriteMessages(ctx, kafkaMsg); err != nil {
		log.Printf("producer: publish task %s: %v", msg.TaskID, err)
		return fmt.Errorf("publish task %s: %w", msg.TaskID, err)
	}
	return nil
}

// Close закрывает продюсера и освобождает соединения с брокером.
// Повторный вызов безопасен и возвращает тот же результат, что и первый.
func (p *KafkaProducer) Close() error {
	p.closeOnce.Do(func() {
		p.closeErr = p.writer.Close()
	})
	return p.closeErr
}
