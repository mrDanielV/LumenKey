// Package server_test содержит тесты хендлеров пакета server.
package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"lumenkey/internal/config"
	"lumenkey/internal/producer"
	"lumenkey/internal/server"
	"lumenkey/internal/store"
)

// testConfig — минимальный конфиг для тестов: default_model задан, а
// kafka.write_timeout_seconds ненулевой, иначе контекст публикации истёк бы сразу.
func testConfig() *config.Config {
	return &config.Config{
		Server: config.ServerConfig{Port: "8080", StaticDir: "web"},
		AI:     config.AIConfig{TimeoutSeconds: 1},
		Models: []config.ModelConfig{
			{Model: "deepseek-chat", BaseURL: "http://localhost"},
		},
		DefaultModel: "deepseek-chat",
		Kafka: config.KafkaConfig{
			BootstrapServers:  []string{"kafka:29092"},
			Topic:             "requests",
			Partitions:        3,
			ReplicationFactor: 1,
			GroupID:           "workers",
			WTSeconds:         3,
		},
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

// publishCall — зафиксированные в момент вызова Publish сообщение и состояние
// контекста: после возврата из хендлера его собственный defer cancel() уже
// отменяет контекст публикации, поэтому проверять нужно снимок на момент вызова.
type publishCall struct {
	msg         producer.Message
	ctxErr      error         // ctx.Err() в момент вызова
	hasDeadline bool          // задан ли дедлайн
	remaining   time.Duration // сколько оставалось до дедлайна в момент вызова
}

// spyProducer — мок MessageProducer: запоминает опубликованные сообщения,
// умеет возвращать заданную ошибку публикации и писать метку в общий журнал
// вызовов (для проверки порядка «Set → Publish»).
type spyProducer struct {
	mu     sync.Mutex
	calls  []publishCall
	err    error
	events *[]string
}

// Publish запоминает сообщение (или возвращает заданную ошибку).
func (p *spyProducer) Publish(ctx context.Context, msg producer.Message) error {
	call := publishCall{msg: msg, ctxErr: ctx.Err()}
	if deadline, ok := ctx.Deadline(); ok {
		call.hasDeadline = true
		call.remaining = time.Until(deadline)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	p.calls = append(p.calls, call)
	if p.events != nil {
		*p.events = append(*p.events, "publish")
	}
	return p.err
}

// Close освобождает ресурсы. Моку освобождать нечего.
func (p *spyProducer) Close() error { return nil }

// messages возвращает копию списка опубликованных сообщений.
func (p *spyProducer) messages() []producer.Message {
	p.mu.Lock()
	defer p.mu.Unlock()

	msgs := make([]producer.Message, 0, len(p.calls))
	for _, c := range p.calls {
		msgs = append(msgs, c.msg)
	}
	return msgs
}

// publishCalls возвращает копию списка вызовов Publish.
func (p *spyProducer) publishCalls() []publishCall {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]publishCall(nil), p.calls...)
}

// eventStore — обёртка над TaskStore, дописывающая метку "set" в общий журнал
// вызовов, чтобы тест мог проверить порядок операций хендлера.
type eventStore struct {
	store.TaskStore
	events *[]string
}

// Set пишет метку в журнал и делегирует вызов вложенному хранилищу.
func (s eventStore) Set(ctx context.Context, taskID string, task store.Task) error {
	*s.events = append(*s.events, "set")
	return s.TaskStore.Set(ctx, taskID, task)
}

// newTestRouterWithDeps собирает роутер с переданными зависимостями.
func newTestRouterWithDeps(st store.TaskStore, prod producer.MessageProducer) http.Handler {
	return server.NewRouter(st, prod, testConfig())
}

// newTestRouter собирает роутер с in-memory хранилищем и мок-продюсером и
// возвращает их вместе с роутером, чтобы тесты могли проверять вызовы.
func newTestRouter(t *testing.T) (http.Handler, store.TaskStore, *spyProducer) {
	t.Helper()

	st := store.NewMemoryStore()
	prod := &spyProducer{}
	return newTestRouterWithDeps(st, prod), st, prod
}

// postGenerate выполняет POST /api/generate через роутер.
func postGenerate(router http.Handler, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/api/generate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

// getStatus выполняет GET /api/status/{task_id} через роутер.
func getStatus(router http.Handler, taskID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/api/status/"+taskID, nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

// TestGenerate_Valid — валидный запрос возвращает 202, непустой task_id, а в
// продюсер уходит сообщение с тем же task_id, prompt и api_key из запроса.
func TestGenerate_Valid(t *testing.T) {
	router, st, prod := newTestRouter(t)

	rec := postGenerate(router, `{"prompt":"hello","api_key":"test-key"}`)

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
		t.Fatalf("ожидали непустой task_id, получили пустую строку")
	}

	// В продюсер ушло ровно одно сообщение с task_id из ответа.
	msgs := prod.messages()
	if len(msgs) != 1 {
		t.Fatalf("ожидали один вызов Publish, получили %d", len(msgs))
	}
	msg := msgs[0]
	if msg.TaskID != resp.TaskID {
		t.Errorf("ожидали TaskID=%q в сообщении, получили %q", resp.TaskID, msg.TaskID)
	}
	if msg.Prompt != "hello" {
		t.Errorf("ожидали Prompt=%q, получили %q", "hello", msg.Prompt)
	}
	if msg.APIKey != "test-key" {
		t.Errorf("ожидали APIKey=%q, получили %q", "test-key", msg.APIKey)
	}

	// В хранилище записан статус pending.
	task, ok, err := st.Get(context.Background(), resp.TaskID)
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки чтения статуса, получили %v", err)
	}
	if !ok {
		t.Fatalf("ожидали запись status:%s в хранилище, получили её отсутствие", resp.TaskID)
	}
	if task.Status != "pending" {
		t.Errorf("ожидали status=pending, получили %q", task.Status)
	}
}

// TestGenerate_MissingAPIKey — запрос без api_key возвращает 400 и ничего не публикует.
func TestGenerate_MissingAPIKey(t *testing.T) {
	router, _, prod := newTestRouter(t)

	rec := postGenerate(router, `{"prompt":"hello"}`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ожидали код 400, получили %d", rec.Code)
	}
	if msgs := prod.messages(); len(msgs) != 0 {
		t.Errorf("ожидали отсутствие вызовов Publish, получили %d", len(msgs))
	}
}

// TestGenerate_MissingPrompt — запрос без prompt возвращает 400 и ничего не публикует.
func TestGenerate_MissingPrompt(t *testing.T) {
	router, _, prod := newTestRouter(t)

	rec := postGenerate(router, `{"api_key":"test-key"}`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ожидали код 400, получили %d", rec.Code)
	}
	if msgs := prod.messages(); len(msgs) != 0 {
		t.Errorf("ожидали отсутствие вызовов Publish, получили %d", len(msgs))
	}
}

// TestGenerate_InvalidJSON — битое тело возвращает 400 и ничего не публикует.
func TestGenerate_InvalidJSON(t *testing.T) {
	router, _, prod := newTestRouter(t)

	rec := postGenerate(router, `{invalid`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("ожидали код 400, получили %d", rec.Code)
	}
	if msgs := prod.messages(); len(msgs) != 0 {
		t.Errorf("ожидали отсутствие вызовов Publish, получили %d", len(msgs))
	}
}

// TestGenerate_DefaultModelMissing — без default_model задача не принимается:
// 500 без записи статуса и без публикации.
func TestGenerate_DefaultModelMissing(t *testing.T) {
	st := store.NewMemoryStore()
	prod := &spyProducer{}
	cfg := testConfig()
	cfg.DefaultModel = ""
	router := server.NewRouter(st, prod, cfg)

	rec := postGenerate(router, `{"prompt":"hello","api_key":"test-key"}`)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("ожидали код 500, получили %d", rec.Code)
	}
	if msgs := prod.messages(); len(msgs) != 0 {
		t.Errorf("ожидали отсутствие вызовов Publish, получили %d", len(msgs))
	}
}

// TestGenerate_PublishError — ошибка публикации в Kafka даёт 500 и текст ошибки контракта.
func TestGenerate_PublishError(t *testing.T) {
	st := store.NewMemoryStore()
	prod := &spyProducer{err: errors.New("kafka is down")}
	router := newTestRouterWithDeps(st, prod)

	rec := postGenerate(router, `{"prompt":"hello","api_key":"test-key"}`)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("ожидали код 500, получили %d", rec.Code)
	}

	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("ожидали валидный JSON в ответе, получили ошибку: %v", err)
	}
	if resp.Error != "failed to publish task" {
		t.Errorf("ожидали error=%q, получили %q", "failed to publish task", resp.Error)
	}
}

// TestStatus_NotFound — неизвестный task_id возвращает 404.
func TestStatus_NotFound(t *testing.T) {
	router, _, _ := newTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/api/status/nonexistent", nil)
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("ожидали код 404, получили %d", rec.Code)
	}
}

// TestStatus_Found — известный task_id возвращает 200 и {"status":"pending"}.
func TestStatus_Found(t *testing.T) {
	router, st, _ := newTestRouter(t)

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
	router, st, _ := newTestRouter(t)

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
	router, st, _ := newTestRouter(t)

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

// TestGenerate_StoreSetError — ошибка хранилища при записи pending даёт 500,
// при этом задача в Kafka не публикуется.
func TestGenerate_StoreSetError(t *testing.T) {
	prod := &spyProducer{}
	router := newTestRouterWithDeps(failingStore{}, prod)

	rec := postGenerate(router, `{"prompt":"hello","api_key":"test-key"}`)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("ожидали код 500, получили %d", rec.Code)
	}
	if msgs := prod.messages(); len(msgs) != 0 {
		t.Errorf("ожидали отсутствие вызовов Publish при ошибке Set, получили %d", len(msgs))
	}
}

// TestGenerate_OrderSetBeforePublish — статус pending пишется до публикации,
// иначе воркер может начать обработку задачи, которой ещё нет в хранилище.
func TestGenerate_OrderSetBeforePublish(t *testing.T) {
	var events []string
	st := eventStore{TaskStore: store.NewMemoryStore(), events: &events}
	prod := &spyProducer{events: &events}
	router := newTestRouterWithDeps(st, prod)

	rec := postGenerate(router, `{"prompt":"hello","api_key":"test-key"}`)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("ожидали код 202, получили %d", rec.Code)
	}
	const want = "set,publish"
	if got := strings.Join(events, ","); got != want {
		t.Errorf("ожидали порядок вызовов %q, получили %q", want, got)
	}
}

// TestGenerate_PublishContext — публикация идёт с таймаутом из
// kafka.write_timeout_seconds и не зависит от отмены контекста запроса:
// задача уже принята, обрыв соединения клиентом не должен её терять.
func TestGenerate_PublishContext(t *testing.T) {
	st := store.NewMemoryStore()
	prod := &spyProducer{}
	router := newTestRouterWithDeps(st, prod)

	// Контекст запроса отменён ещё до входа в хендлер: публикация отвязана от
	// него через context.WithoutCancel и должна пройти с собственным таймаутом.
	reqCtx, cancel := context.WithCancel(context.Background())
	cancel()

	req := httptest.NewRequest(http.MethodPost, "/api/generate",
		strings.NewReader(`{"prompt":"hello","api_key":"test-key"}`)).WithContext(reqCtx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("ожидали код 202, получили %d", rec.Code)
	}

	calls := prod.publishCalls()
	if len(calls) != 1 {
		t.Fatalf("ожидали один вызов Publish, получили %d", len(calls))
	}
	call := calls[0]

	if call.ctxErr != nil {
		t.Errorf("ожидали, что контекст публикации не отменён, получили %v", call.ctxErr)
	}
	if !call.hasDeadline {
		t.Fatalf("ожидали дедлайн публикации из kafka.write_timeout_seconds, получили его отсутствие")
	}
	const maxWait = 3 * time.Second
	if call.remaining <= 0 || call.remaining > maxWait {
		t.Errorf("ожидали дедлайн в пределах (0; %v], получили %v", maxWait, call.remaining)
	}
}

// TestStatus_StoreGetError — ошибка хранилища при чтении статуса даёт 500.
func TestStatus_StoreGetError(t *testing.T) {
	router := newTestRouterWithDeps(failingStore{}, &spyProducer{})

	rec := getStatus(router, "test-id")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("ожидали код 500, получили %d", rec.Code)
	}
}
