// Package kafka содержит Kafka-консюмер воркера: читает сообщения из топика
// requests и обрабатывает их через Worker (at-least-once, ручной коммит).
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"lumenkey/internal/config"
	"lumenkey/internal/producer"
	"lumenkey/internal/worker"
)

const (
	// fetchMaxWait — сколько kafka-go ждёт наполнения батча, прежде чем вернуть
	// накопленные сообщения. Небольшое значение нужно, чтобы цикл консюмера
	// живо реагировал на отмену ctx (graceful shutdown).
	fetchMaxWait = time.Second
	// fetchMinBytes — минимальный размер ответа брокера. 1 байт: сообщение
	// отдаётся сразу, без ожидания наполнения батча.
	fetchMinBytes = 1
	// fetchMaxBytes — максимальный размер батча (10 МиБ).
	fetchMaxBytes = 10 << 20
	// defaultRetryDelay — пауза после ошибки FetchMessage (кроме отмены ctx),
	// чтобы не крутить цикл вхолостую при недоступном брокере.
	defaultRetryDelay = time.Second
)

// messageReader — минимальная часть kafka.Reader, нужная консюмеру:
// чтение сообщения, ручной коммит и закрытие. Выделена, чтобы в тестах
// подменять брокер моком.
type messageReader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

// Consumer читает сообщения из Kafka и обрабатывает их через Worker.
// Коммит оффсета делается вручную и только после обработки сообщения
// (at-least-once): при сбое записи статуса сообщение будет перечитано.
type Consumer struct {
	reader messageReader
	worker *worker.Worker

	// model и baseURL — модель DeepSeek и её endpoint для обработки сообщений
	// (в Message их нет: контракт топика — task_id/prompt/api_key).
	model   string
	baseURL string

	// retryDelay — пауза после ошибки FetchMessage (в тестах уменьшается).
	retryDelay time.Duration

	// closeOnce делает Close идемпотентным: повторный вызов не трогает reader
	// и возвращает тот же результат, что и первый.
	closeOnce sync.Once
	closeErr  error
}

// NewKafkaConsumer создаёт консюмер для топика cfg.Topic в группе cfg.GroupID
// по адресам cfg.BootstrapServers. kafka-go с заданной группой сразу запускает
// фоновый цикл чтения (подключение к брокеру начинается без ожидания Run).
func NewKafkaConsumer(cfg config.KafkaConfig, w *worker.Worker, model, baseURL string) *Consumer {
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		// Brokers — список bootstrap-серверов брокера.
		Brokers: cfg.BootstrapServers,
		// GroupID — группа консюмеров: сообщения топика делятся между воркерами.
		GroupID: cfg.GroupID,
		// Topic — топик с запросами.
		Topic: cfg.Topic,
		// StartOffset — если у группы нет сохранённого оффсета, читаем с начала.
		StartOffset: kafkago.FirstOffset,
		// CommitInterval: 0 — ручной коммит через CommitMessages, только после
		// успешной обработки сообщения.
		CommitInterval: 0,
		// MaxWait — ограничивает ожидание в FetchMessage, чтобы цикл реагировал
		// на ctx.Done().
		MaxWait:  fetchMaxWait,
		MinBytes: fetchMinBytes,
		MaxBytes: fetchMaxBytes,
	})
	return newConsumerWithReader(reader, w, model, baseURL)
}

// newConsumerWithReader создаёт консюмер поверх готового reader'а.
// Используется в тестах для подмены Kafka моком.
func newConsumerWithReader(r messageReader, w *worker.Worker, model, baseURL string) *Consumer {
	return &Consumer{
		reader:     r,
		worker:     w,
		model:      model,
		baseURL:    baseURL,
		retryDelay: defaultRetryDelay,
	}
}

// Run читает и обрабатывает сообщения до отмены ctx (graceful shutdown).
// Обработка синхронная: при отмене ctx цикл дожидается завершения текущего
// сообщения, после чего закрывает reader. Незакоммиченное сообщение при
// shutdown не коммитится и будет перечитано при следующем старте (at-least-once).
func (c *Consumer) Run(ctx context.Context) {
	defer func() {
		if err := c.Close(); err != nil {
			log.Printf("consumer: close reader: %v", err)
		}
	}()

	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				log.Printf("consumer: stop fetching: %v", err)
				return
			}
			log.Printf("consumer: fetch message: %v", err)
			if !c.wait(ctx, c.retryDelay) {
				return
			}
			continue
		}
		c.handle(ctx, msg)
	}
}

// handle обрабатывает одно сообщение: разбирает JSON, вызывает воркер и
// коммитит сообщение, если оно обработано (или признано «ядовитым»).
// Prompt и api_key не логируются — только task_id, оффсет и ошибки.
func (c *Consumer) handle(ctx context.Context, msg kafkago.Message) {
	var m producer.Message
	if err := json.Unmarshal(msg.Value, &m); err != nil {
		// Ядовитое сообщение не перечитываем бесконечно: логируем и коммитим.
		log.Printf("consumer: drop malformed message %s[%d]@%d: %v",
			msg.Topic, msg.Partition, msg.Offset, err)
		c.commit(ctx, msg)
		return
	}

	if err := c.worker.Process(m.TaskID, m.Prompt, m.APIKey, c.model, c.baseURL); err != nil {
		// Статус не записан (сбой хранилища): не коммитим — брокер отдаст
		// сообщение снова. Воркер при этом не падает.
		log.Printf("consumer: task %s not processed, message will be redelivered: %v", m.TaskID, err)
		return
	}
	c.commit(ctx, msg)
}

// commit коммитит оффсет обработанного сообщения. При отменённом ctx коммит
// не делается: сообщение перечитается после рестарта (at-least-once).
func (c *Consumer) commit(ctx context.Context, msg kafkago.Message) {
	if ctx.Err() != nil {
		log.Printf("consumer: skip commit %s[%d]@%d: %v",
			msg.Topic, msg.Partition, msg.Offset, ctx.Err())
		return
	}
	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		log.Printf("consumer: commit %s[%d]@%d: %v", msg.Topic, msg.Partition, msg.Offset, err)
	}
}

// wait ждёт d или отмены ctx. Возвращает false, если ctx отменён.
func (c *Consumer) wait(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Close закрывает reader. Повторный вызов безопасен и возвращает тот же
// результат, что и первый.
func (c *Consumer) Close() error {
	c.closeOnce.Do(func() {
		c.closeErr = c.reader.Close()
	})
	return c.closeErr
}
