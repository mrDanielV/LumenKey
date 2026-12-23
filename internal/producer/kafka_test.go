// Package producer содержит внутренний тест Kafka-продюсера: подменяет
// kafka.Writer моком и проверяет настройки, которые NewKafkaProducer кладёт
// в реальный writer. Docker для этих тестов не нужен.
package producer

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"lumenkey/internal/config"
)

// testKafkaConfig — валидная секция kafka для тестов.
func testKafkaConfig() config.KafkaConfig {
	return config.KafkaConfig{
		BootstrapServers:  []string{"kafka:29092"},
		Topic:             "requests",
		Partitions:        3,
		ReplicationFactor: 1,
		GroupID:           "workers",
		WTSeconds:         3,
	}
}

// mockWriter — мок messageWriter: запоминает полученные сообщения и ошибки,
// которые нужно вернуть из WriteMessages/Close.
type mockWriter struct {
	messages [][]kafka.Message
	contexts []context.Context

	writeErr error
	closeErr error

	closeCalls int
}

// WriteMessages запоминает сообщения (или возвращает заданную ошибку).
func (m *mockWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	m.contexts = append(m.contexts, ctx)
	m.messages = append(m.messages, msgs)
	return m.writeErr
}

// Close считает вызовы и возвращает заданную ошибку.
func (m *mockWriter) Close() error {
	m.closeCalls++
	return m.closeErr
}

// TestKafkaProducer_Publish — Publish передаёт в writer Key=task_id и
// Value=JSON с полями task_id/prompt/api_key, а также пробрасывает ctx.
func TestKafkaProducer_Publish(t *testing.T) {
	mock := &mockWriter{}
	p := newKafkaProducerWithWriter(mock)

	type ctxKey string
	const key ctxKey = "test-key"
	ctx := context.WithValue(context.Background(), key, "test-value")

	msg := Message{
		TaskID: "task-123",
		Prompt: "привет, \"мир\"\nвторая строка",
		APIKey: "sk-secret",
	}
	if err := p.Publish(ctx, msg); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при публикации, получили %v", err)
	}

	if len(mock.messages) != 1 {
		t.Fatalf("ожидали 1 вызов WriteMessages, получили %d", len(mock.messages))
	}
	if len(mock.messages[0]) != 1 {
		t.Fatalf("ожидали 1 сообщение в вызове WriteMessages, получили %d", len(mock.messages[0]))
	}

	sent := mock.messages[0][0]
	if string(sent.Key) != msg.TaskID {
		t.Errorf("ожидали Key=%q, получили %q", msg.TaskID, string(sent.Key))
	}

	// Значение — JSON, который разбирается обратно в Message без потерь.
	var decoded Message
	if err := json.Unmarshal(sent.Value, &decoded); err != nil {
		t.Fatalf("ожидали валидный JSON в Value, получили ошибку %v (value=%q)", err, string(sent.Value))
	}
	if decoded != msg {
		t.Errorf("ожидали сообщение %+v, получили %+v", msg, decoded)
	}

	// Теги JSON зафиксированы контрактом топика requests.
	for _, field := range []string{`"task_id"`, `"prompt"`, `"api_key"`} {
		if !strings.Contains(string(sent.Value), field) {
			t.Errorf("ожидали поле %s в JSON сообщения, получили %q", field, string(sent.Value))
		}
	}

	// Топик задаётся на writer'е, в самом сообщении он не обязателен.
	if sent.Topic != "" {
		t.Errorf("ожидали пустой Topic у сообщения, получили %q", sent.Topic)
	}

	if len(mock.contexts) != 1 || mock.contexts[0] != ctx {
		t.Errorf("ожидали, что WriteMessages получит переданный ctx")
	}
}

// TestKafkaProducer_Publish_WriteError — ошибка writer'а возвращается из Publish.
func TestKafkaProducer_Publish_WriteError(t *testing.T) {
	wantErr := errors.New("kafka: broker not available")
	mock := &mockWriter{writeErr: wantErr}
	p := newKafkaProducerWithWriter(mock)

	err := p.Publish(context.Background(), Message{TaskID: "task-err", Prompt: "текст", APIKey: "sk-secret"})
	if err == nil {
		t.Fatalf("ожидали ошибку публикации, получили nil")
	}
	if !errors.Is(err, wantErr) {
		t.Errorf("ожидали ошибку %v, получили %v", wantErr, err)
	}
	// В тексте ошибки не должно быть промпта и api_key.
	if strings.Contains(err.Error(), "sk-secret") || strings.Contains(err.Error(), "текст") {
		t.Errorf("ошибка не должна содержать api_key/prompt, получили %q", err.Error())
	}
}

// TestKafkaProducer_Close_Idempotent — повторный Close безопасен и не трогает
// writer повторно; результат берётся из первого вызова.
func TestKafkaProducer_Close_Idempotent(t *testing.T) {
	mock := &mockWriter{}
	p := newKafkaProducerWithWriter(mock)

	if err := p.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при первом Close, получили %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при повторном Close, получили %v", err)
	}
	if mock.closeCalls != 1 {
		t.Errorf("ожидали 1 вызов Close у writer'а, получили %d", mock.closeCalls)
	}
}

// TestKafkaProducer_Close_KeepsFirstResult — ошибка первого Close возвращается
// и при повторных вызовах, writer при этом не вызывается снова.
func TestKafkaProducer_Close_KeepsFirstResult(t *testing.T) {
	wantErr := errors.New("kafka: close failed")
	mock := &mockWriter{closeErr: wantErr}
	p := newKafkaProducerWithWriter(mock)

	if err := p.Close(); !errors.Is(err, wantErr) {
		t.Fatalf("ожидали ошибку %v при первом Close, получили %v", wantErr, err)
	}
	if err := p.Close(); !errors.Is(err, wantErr) {
		t.Errorf("ожидали ту же ошибку %v при повторном Close, получили %v", wantErr, err)
	}
	if mock.closeCalls != 1 {
		t.Errorf("ожидали 1 вызов Close у writer'а, получили %d", mock.closeCalls)
	}
}

// TestKafkaProducer_Close_RealWriter — Close реального kafka.Writer (без
// соединения с брокером) идемпотентен.
func TestKafkaProducer_Close_RealWriter(t *testing.T) {
	p := NewKafkaProducer(testKafkaConfig())

	if err := p.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при первом Close, получили %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при повторном Close, получили %v", err)
	}
}

// TestNewKafkaProducer_AppliesConfig — адрес брокера, топик, таймаут записи,
// подтверждения и балансировщик берутся из KafkaConfig.
func TestNewKafkaProducer_AppliesConfig(t *testing.T) {
	cfg := testKafkaConfig()

	p := NewKafkaProducer(cfg)
	t.Cleanup(func() { _ = p.Close() })

	w, ok := p.writer.(*kafka.Writer)
	if !ok {
		t.Fatalf("ожидали writer типа *kafka.Writer, получили %T", p.writer)
	}

	if w.Addr == nil {
		t.Fatalf("ожидали заполненный Addr, получили nil")
	}
	if got := w.Addr.String(); got != "kafka:29092" {
		t.Errorf("ожидали Addr=kafka:29092, получили %q", got)
	}
	if w.Topic != cfg.Topic {
		t.Errorf("ожидали Topic=%q, получили %q", cfg.Topic, w.Topic)
	}

	const wantTimeout = 3 * time.Second
	if w.WriteTimeout != wantTimeout {
		t.Errorf("ожидали WriteTimeout=%v, получили %v", wantTimeout, w.WriteTimeout)
	}
	if w.RequiredAcks != kafka.RequireAll {
		t.Errorf("ожидали RequiredAcks=RequireAll, получили %v", w.RequiredAcks)
	}
	if _, ok := w.Balancer.(*kafka.Hash); !ok {
		t.Errorf("ожидали Balancer типа *kafka.Hash, получили %T", w.Balancer)
	}
	if w.Async {
		t.Errorf("ожидали Async=false, получили true")
	}
	if w.AllowAutoTopicCreation {
		t.Errorf("ожидали AllowAutoTopicCreation=false, получили true")
	}
}

// TestNewKafkaProducer_MultipleBootstrapServers — список bootstrap-серверов
// целиком попадает в Addr.
func TestNewKafkaProducer_MultipleBootstrapServers(t *testing.T) {
	cfg := testKafkaConfig()
	cfg.BootstrapServers = []string{"kafka1:29092", "kafka2:29092"}

	p := NewKafkaProducer(cfg)
	t.Cleanup(func() { _ = p.Close() })

	w, ok := p.writer.(*kafka.Writer)
	if !ok {
		t.Fatalf("ожидали writer типа *kafka.Writer, получили %T", p.writer)
	}

	const want = "kafka1:29092,kafka2:29092"
	if got := w.Addr.String(); got != want {
		t.Errorf("ожидали Addr=%q, получили %q", want, got)
	}
}
