// Package kafka содержит внутренние тесты Kafka-консюмера: подменяет
// kafka.Reader моком и проверяет цикл обработки, ручные коммиты и graceful
// shutdown. Docker для этих тестов не нужен.
package kafka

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

	kafkago "github.com/segmentio/kafka-go"

	"lumenkey/internal/config"
	"lumenkey/internal/producer"
	"lumenkey/internal/store"
	"lumenkey/internal/worker"
)

const (
	// testTimeout — сколько тест ждёт событий консюмера.
	testTimeout = 2 * time.Second
	// testWriteTimeout — таймаут записи статуса в хранилище.
	testWriteTimeout = time.Second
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

// fetchResult — запланированный результат одного вызова FetchMessage.
type fetchResult struct {
	msg kafkago.Message
	err error
}

// mockReader — мок messageReader. Отдаёт заранее заданные результаты
// FetchMessage по очереди, а когда сценарий исчерпан, ждёт отмены ctx и
// возвращает ctx.Err() — как настоящий kafka.Reader. Запоминает коммиты и
// вызовы Close.
type mockReader struct {
	mu         sync.Mutex
	fetches    []fetchResult
	committed  []kafkago.Message
	commitErr  error
	closeErr   error
	closeCalls int
}

// newMockReader создаёт мок с заданным сценарием чтения.
func newMockReader(fetches ...fetchResult) *mockReader {
	return &mockReader{fetches: fetches}
}

// FetchMessage отдаёт следующий запланированный результат; когда сценарий
// исчерпан — блокируется до отмены ctx, как настоящий kafka.Reader.
func (r *mockReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()
	if len(r.fetches) > 0 {
		res := r.fetches[0]
		r.fetches = r.fetches[1:]
		r.mu.Unlock()
		return res.msg, res.err
	}
	r.mu.Unlock()

	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

// CommitMessages запоминает закоммиченные сообщения и возвращает заданную ошибку.
func (r *mockReader) CommitMessages(_ context.Context, msgs ...kafkago.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.committed = append(r.committed, msgs...)
	return r.commitErr
}

// Close считает вызовы и возвращает заданную ошибку.
func (r *mockReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeCalls++
	return r.closeErr
}

// committedCount возвращает число попыток коммита.
func (r *mockReader) committedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.committed)
}

// committedMessages возвращает копию закоммиченных сообщений.
func (r *mockReader) committedMessages() []kafkago.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]kafkago.Message(nil), r.committed...)
}

// closeCount возвращает число вызовов Close.
func (r *mockReader) closeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closeCalls
}

// spyStore — хранилище-шпион: запоминает записанные задачи, сообщает о каждой
// записи в канал written и умеет падать на первых failLeft вызовах Set
// (имитация недоступного Redis).
type spyStore struct {
	mu       sync.Mutex
	tasks    map[string]store.Task
	sets     []string
	failLeft int
	setErr   error

	// written получает task_id при каждом вызове Set.
	written chan string
}

// newSpyStore создаёт пустое хранилище-шпион.
func newSpyStore() *spyStore {
	return &spyStore{
		tasks:   make(map[string]store.Task),
		written: make(chan string, 16),
	}
}

// Set сохраняет задачу (или возвращает заданную ошибку, пока failLeft > 0).
func (s *spyStore) Set(_ context.Context, taskID string, task store.Task) error {
	s.mu.Lock()
	s.sets = append(s.sets, taskID)
	var err error
	if s.failLeft > 0 {
		s.failLeft--
		err = s.setErr
	}
	if err == nil {
		s.tasks[taskID] = task
	}
	s.mu.Unlock()

	select {
	case s.written <- taskID:
	default:
	}
	return err
}

// Get возвращает сохранённую задачу.
func (s *spyStore) Get(_ context.Context, taskID string) (store.Task, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	return task, ok, nil
}

// Close ничего не делает.
func (s *spyStore) Close() error { return nil }

// task возвращает сохранённую задачу и признак её наличия.
func (s *spyStore) task(taskID string) (store.Task, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	return task, ok
}

// setCount возвращает число вызовов Set.
func (s *spyStore) setCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sets)
}

// kafkaMessage собирает сообщение топика requests с JSON-телом producer.Message.
func kafkaMessage(t *testing.T, offset int64, m producer.Message) kafkago.Message {
	t.Helper()
	value, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("не удалось собрать JSON сообщения: %v", err)
	}
	return kafkago.Message{
		Topic:     "requests",
		Partition: 0,
		Offset:    offset,
		Key:       []byte(m.TaskID),
		Value:     value,
	}
}

// newDeepSeekMock поднимает мок DeepSeek API с переданным хендлером.
func newDeepSeekMock(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// okDeepSeekMock отвечает успешным ответом DeepSeek с текстом content.
func okDeepSeekMock(t *testing.T, content string) *httptest.Server {
	t.Helper()
	return newDeepSeekMock(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"` + content + `"}}]}`))
	})
}

// newTestConsumer собирает консюмер с мок-reader'ом, хранилищем-шпионом и
// указанным endpoint'ом DeepSeek.
func newTestConsumer(r messageReader, st store.TaskStore, baseURL string) *Consumer {
	w := worker.NewWorker(st, testTimeout, testWriteTimeout)
	return newConsumerWithReader(r, w, "deepseek-chat", baseURL)
}

// startConsumer запускает Run в отдельной горутине и возвращает функции
// отмены ctx и ожидания выхода из цикла.
func startConsumer(t *testing.T, c *Consumer) (cancel func(), wait func()) {
	t.Helper()
	ctx, cancelCtx := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()

	wait = func() {
		t.Helper()
		select {
		case <-done:
		case <-time.After(testTimeout):
			t.Fatalf("консюмер не завершился после отмены ctx")
		}
	}
	return cancelCtx, wait
}

// waitFor ждёт выполнения условия cond не дольше testTimeout.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("не дождались: %s", what)
}

// awaitSet ждёт, пока воркер сходит в хранилище за статусом.
func awaitSet(t *testing.T, st *spyStore) {
	t.Helper()
	select {
	case <-st.written:
	case <-time.After(testTimeout):
		t.Fatalf("не дождались записи статуса в хранилище")
	}
}

// TestConsumer_Run_ProcessesMessage — валидное сообщение обрабатывается
// воркером (статус done в сторе) и коммитится; при отмене ctx цикл выходит и
// закрывает reader.
func TestConsumer_Run_ProcessesMessage(t *testing.T) {
	srv := okDeepSeekMock(t, "привет")
	msg := kafkaMessage(t, 7, producer.Message{
		TaskID: "task-1",
		Prompt: "скажи привет",
		APIKey: "sk-secret",
	})

	reader := newMockReader(fetchResult{msg: msg})
	st := newSpyStore()
	c := newTestConsumer(reader, st, srv.URL)

	cancel, wait := startConsumer(t, c)
	waitFor(t, "коммит обработанного сообщения", func() bool { return reader.committedCount() == 1 })
	cancel()
	wait()

	task, ok := st.task("task-1")
	if !ok {
		t.Fatalf("ожидали записанный статус task-1, получили его отсутствие")
	}
	if task.Status != "done" {
		t.Fatalf("ожидали Status=done, получили %q (Error=%q)", task.Status, task.Error)
	}
	if task.Data != "привет" {
		t.Errorf("ожидали Data=%q, получили %q", "привет", task.Data)
	}

	committed := reader.committedMessages()
	if committed[0].Offset != msg.Offset {
		t.Errorf("ожидали коммит сообщения с offset=%d, получили %d", msg.Offset, committed[0].Offset)
	}
	if string(committed[0].Key) != "task-1" {
		t.Errorf("ожидали Key=%q у закоммиченного сообщения, получили %q", "task-1", string(committed[0].Key))
	}
	if got := reader.closeCount(); got != 1 {
		t.Errorf("ожидали 1 вызов Close у reader'а, получили %d", got)
	}
}

// TestConsumer_Run_MalformedJSON — битый JSON не роняет консюмер и не доходит
// до воркера, но коммитится: «ядовитое» сообщение не должно зацикливать чтение.
func TestConsumer_Run_MalformedJSON(t *testing.T) {
	srv := okDeepSeekMock(t, "не используется")
	bad := kafkago.Message{
		Topic:     "requests",
		Partition: 2,
		Offset:    5,
		Value:     []byte(`{"task_id":`),
	}

	reader := newMockReader(fetchResult{msg: bad})
	st := newSpyStore()
	c := newTestConsumer(reader, st, srv.URL)

	cancel, wait := startConsumer(t, c)
	waitFor(t, "коммит сообщения с битым JSON", func() bool { return reader.committedCount() == 1 })
	cancel()
	wait()

	if got := st.setCount(); got != 0 {
		t.Errorf("ожидали, что битый JSON не дойдёт до воркера (0 записей в стор), получили %d", got)
	}
	committed := reader.committedMessages()
	if committed[0].Offset != bad.Offset || committed[0].Partition != bad.Partition {
		t.Errorf("ожидали коммит сообщения %d@%d, получили %d@%d",
			bad.Partition, bad.Offset, committed[0].Partition, committed[0].Offset)
	}
}

// TestConsumer_Run_StoreErrorDoesNotCommit — сбой записи статуса (Redis) не
// коммитит сообщение (перечитается) и не роняет консюмер: следующее сообщение
// обрабатывается штатно.
func TestConsumer_Run_StoreErrorDoesNotCommit(t *testing.T) {
	srv := okDeepSeekMock(t, "ответ")
	first := kafkaMessage(t, 10, producer.Message{TaskID: "task-1", Prompt: "первый", APIKey: "sk-secret"})
	second := kafkaMessage(t, 11, producer.Message{TaskID: "task-2", Prompt: "второй", APIKey: "sk-secret"})

	reader := newMockReader(fetchResult{msg: first}, fetchResult{msg: second})
	st := newSpyStore()
	st.failLeft = 1
	st.setErr = errors.New("redis is down")
	c := newTestConsumer(reader, st, srv.URL)

	cancel, wait := startConsumer(t, c)
	// Первое сообщение: Set упал → коммита нет.
	awaitSet(t, st)
	// Второе сообщение: Set прошёл → коммит.
	waitFor(t, "коммит второго сообщения", func() bool { return reader.committedCount() == 1 })
	cancel()
	wait()

	if got := reader.committedCount(); got != 1 {
		t.Errorf("ожидали ровно 1 коммит (второго сообщения), получили %d", got)
	}
	committed := reader.committedMessages()
	if committed[0].Offset != second.Offset {
		t.Errorf("ожидали коммит сообщения с offset=%d, получили %d", second.Offset, committed[0].Offset)
	}
	if _, ok := st.task("task-1"); ok {
		t.Errorf("ожидали, что статус task-1 не записан из-за ошибки хранилища")
	}
	task, ok := st.task("task-2")
	if !ok || task.Status != "done" {
		t.Errorf("ожидали записанный статус done для task-2, получили %+v (ok=%v)", task, ok)
	}
}

// TestConsumer_Run_FetchErrorRetries — ошибка FetchMessage (не отмена ctx)
// логируется, воркер не падает: после паузы чтение продолжается.
func TestConsumer_Run_FetchErrorRetries(t *testing.T) {
	srv := okDeepSeekMock(t, "ответ")
	msg := kafkaMessage(t, 3, producer.Message{TaskID: "task-1", Prompt: "промпт", APIKey: "sk-secret"})

	reader := newMockReader(
		fetchResult{err: errors.New("kafka: broker not available")},
		fetchResult{msg: msg},
	)
	st := newSpyStore()
	c := newTestConsumer(reader, st, srv.URL)
	const retryDelay = 50 * time.Millisecond
	c.retryDelay = retryDelay

	started := time.Now()
	cancel, wait := startConsumer(t, c)
	waitFor(t, "обработку после ошибки чтения", func() bool { return reader.committedCount() == 1 })
	elapsed := time.Since(started)
	cancel()
	wait()

	if elapsed < retryDelay {
		t.Errorf("ожидали паузу %v после ошибки FetchMessage, сообщение обработано через %v", retryDelay, elapsed)
	}
	task, ok := st.task("task-1")
	if !ok || task.Status != "done" {
		t.Errorf("ожидали записанный статус done, получили %+v (ok=%v)", task, ok)
	}
}

// TestConsumer_Run_ExitsOnCanceledContext — отмена ctx выводит цикл из
// FetchMessage, reader закрывается, коммитов нет.
func TestConsumer_Run_ExitsOnCanceledContext(t *testing.T) {
	reader := newMockReader()
	c := newTestConsumer(reader, newSpyStore(), "http://127.0.0.1:1")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatalf("консюмер не вышел из цикла после отмены ctx")
	}

	if got := reader.closeCount(); got != 1 {
		t.Errorf("ожидали 1 вызов Close у reader'а, получили %d", got)
	}
	if got := reader.committedCount(); got != 0 {
		t.Errorf("ожидали отсутствие коммитов при shutdown, получили %d", got)
	}
}

// TestConsumer_Run_ContextCanceledErrorExits — context.Canceled от
// FetchMessage завершает цикл сразу, без паузы на повтор.
func TestConsumer_Run_ContextCanceledErrorExits(t *testing.T) {
	reader := newMockReader(fetchResult{err: context.Canceled})
	c := newTestConsumer(reader, newSpyStore(), "http://127.0.0.1:1")
	c.retryDelay = time.Second

	done := make(chan struct{})
	go func() {
		c.Run(context.Background())
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatalf("консюмер не вышел из цикла при context.Canceled")
	}

	if got := reader.closeCount(); got != 1 {
		t.Errorf("ожидали 1 вызов Close у reader'а, получили %d", got)
	}
}

// TestConsumer_Run_SkipsCommitWhenContextCanceled — если ctx отменён, пока
// сообщение в обработке, обработка доводится до конца (статус записан), но
// сообщение не коммитится и будет перечитано после рестарта.
func TestConsumer_Run_SkipsCommitWhenContextCanceled(t *testing.T) {
	requestSeen := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }

	srv := newDeepSeekMock(t, func(w http.ResponseWriter, _ *http.Request) {
		close(requestSeen)
		<-release
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"ответ"}}]}`))
	})
	// Освобождаем мок DeepSeek раньше, чем srv.Close (cleanup выполняется LIFO).
	t.Cleanup(releaseFn)

	msg := kafkaMessage(t, 1, producer.Message{TaskID: "task-1", Prompt: "промпт", APIKey: "sk-secret"})
	reader := newMockReader(fetchResult{msg: msg})
	st := newSpyStore()
	c := newTestConsumer(reader, st, srv.URL)

	cancel, wait := startConsumer(t, c)
	select {
	case <-requestSeen:
	case <-time.After(testTimeout):
		t.Fatalf("воркер не дошёл до DeepSeek API")
	}
	cancel()
	releaseFn()
	wait()

	if got := reader.committedCount(); got != 0 {
		t.Errorf("ожидали, что при отменённом ctx сообщение не коммитится, коммитов: %d", got)
	}
	task, ok := st.task("task-1")
	if !ok || task.Status != "done" {
		t.Errorf("ожидали записанный статус done (обработка доведена до конца), получили %+v (ok=%v)", task, ok)
	}
}

// TestConsumer_Run_CommitErrorContinues — ошибка CommitMessages логируется,
// но консюмер продолжает читать сообщения.
func TestConsumer_Run_CommitErrorContinues(t *testing.T) {
	srv := okDeepSeekMock(t, "ответ")
	first := kafkaMessage(t, 20, producer.Message{TaskID: "task-1", Prompt: "первый", APIKey: "sk-secret"})
	second := kafkaMessage(t, 21, producer.Message{TaskID: "task-2", Prompt: "второй", APIKey: "sk-secret"})

	reader := newMockReader(fetchResult{msg: first}, fetchResult{msg: second})
	reader.commitErr = errors.New("kafka: commit failed")
	st := newSpyStore()
	c := newTestConsumer(reader, st, srv.URL)

	cancel, wait := startConsumer(t, c)
	waitFor(t, "попытки коммита обоих сообщений", func() bool { return reader.committedCount() == 2 })
	cancel()
	wait()

	// Несмотря на ошибку коммита, обработаны оба сообщения.
	for _, taskID := range []string{"task-1", "task-2"} {
		if task, ok := st.task(taskID); !ok || task.Status != "done" {
			t.Errorf("ожидали статус done для %s, получили %+v (ok=%v)", taskID, task, ok)
		}
	}
}

// TestConsumer_Close_Idempotent — повторный Close безопасен и не трогает
// reader повторно.
func TestConsumer_Close_Idempotent(t *testing.T) {
	reader := newMockReader()
	c := newTestConsumer(reader, newSpyStore(), "http://127.0.0.1:1")

	if err := c.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при первом Close, получили %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при повторном Close, получили %v", err)
	}
	if got := reader.closeCount(); got != 1 {
		t.Errorf("ожидали 1 вызов Close у reader'а, получили %d", got)
	}
}

// TestConsumer_Close_KeepsFirstResult — ошибка первого Close возвращается и
// при повторных вызовах, reader при этом не вызывается снова.
func TestConsumer_Close_KeepsFirstResult(t *testing.T) {
	wantErr := errors.New("kafka: close failed")
	reader := newMockReader()
	reader.closeErr = wantErr
	c := newTestConsumer(reader, newSpyStore(), "http://127.0.0.1:1")

	if err := c.Close(); !errors.Is(err, wantErr) {
		t.Fatalf("ожидали ошибку %v при первом Close, получили %v", wantErr, err)
	}
	if err := c.Close(); !errors.Is(err, wantErr) {
		t.Errorf("ожидали ту же ошибку %v при повторном Close, получили %v", wantErr, err)
	}
	if got := reader.closeCount(); got != 1 {
		t.Errorf("ожидали 1 вызов Close у reader'а, получили %d", got)
	}
}

// TestConsumer_Close_RealReader — Close реального kafka.Reader (без соединения
// с брокером) идемпотентен. Адрес брокера — заведомо недоступный localhost,
// чтобы фоновое подключение kafka-go завершалось сразу.
func TestConsumer_Close_RealReader(t *testing.T) {
	cfg := testKafkaConfig()
	cfg.BootstrapServers = []string{"127.0.0.1:1"}

	w := worker.NewWorker(newSpyStore(), testTimeout, testWriteTimeout)
	c := NewKafkaConsumer(cfg, w, "deepseek-chat", "http://127.0.0.1:1")

	if err := c.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при первом Close, получили %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при повторном Close, получили %v", err)
	}
}

// TestNewKafkaConsumer_AppliesConfig — адреса брокера, группа, топик, ручной
// коммит и параметры чтения берутся из KafkaConfig и констант пакета.
func TestNewKafkaConsumer_AppliesConfig(t *testing.T) {
	cfg := testKafkaConfig()
	const (
		model   = "deepseek-chat"
		baseURL = "https://api.deepseek.com/chat/completions"
	)

	w := worker.NewWorker(newSpyStore(), testTimeout, testWriteTimeout)
	c := NewKafkaConsumer(cfg, w, model, baseURL)
	t.Cleanup(func() { _ = c.Close() })

	r, ok := c.reader.(*kafkago.Reader)
	if !ok {
		t.Fatalf("ожидали reader типа *kafka.Reader, получили %T", c.reader)
	}
	rc := r.Config()

	if got := strings.Join(rc.Brokers, ","); got != "kafka:29092" {
		t.Errorf("ожидали Brokers=kafka:29092, получили %q", got)
	}
	if rc.GroupID != cfg.GroupID {
		t.Errorf("ожидали GroupID=%q, получили %q", cfg.GroupID, rc.GroupID)
	}
	if rc.Topic != cfg.Topic {
		t.Errorf("ожидали Topic=%q, получили %q", cfg.Topic, rc.Topic)
	}
	if rc.StartOffset != kafkago.FirstOffset {
		t.Errorf("ожидали StartOffset=FirstOffset, получили %d", rc.StartOffset)
	}
	if rc.CommitInterval != 0 {
		t.Errorf("ожидали CommitInterval=0 (ручной коммит), получили %v", rc.CommitInterval)
	}
	if rc.MaxWait != fetchMaxWait {
		t.Errorf("ожидали MaxWait=%v, получили %v", fetchMaxWait, rc.MaxWait)
	}
	if rc.MinBytes != fetchMinBytes {
		t.Errorf("ожидали MinBytes=%d, получили %d", fetchMinBytes, rc.MinBytes)
	}
	if rc.MaxBytes != fetchMaxBytes {
		t.Errorf("ожидали MaxBytes=%d, получили %d", fetchMaxBytes, rc.MaxBytes)
	}
	if c.model != model || c.baseURL != baseURL {
		t.Errorf("ожидали model=%q baseURL=%q, получили model=%q baseURL=%q",
			model, baseURL, c.model, c.baseURL)
	}
	if c.retryDelay != defaultRetryDelay {
		t.Errorf("ожидали retryDelay=%v по умолчанию, получили %v", defaultRetryDelay, c.retryDelay)
	}
}

// TestNewKafkaConsumer_MultipleBootstrapServers — список bootstrap-серверов
// целиком попадает в reader.
func TestNewKafkaConsumer_MultipleBootstrapServers(t *testing.T) {
	cfg := testKafkaConfig()
	cfg.BootstrapServers = []string{"127.0.0.1:1", "127.0.0.1:2"}

	w := worker.NewWorker(newSpyStore(), testTimeout, testWriteTimeout)
	c := NewKafkaConsumer(cfg, w, "deepseek-chat", "http://127.0.0.1:1")
	t.Cleanup(func() { _ = c.Close() })

	r, ok := c.reader.(*kafkago.Reader)
	if !ok {
		t.Fatalf("ожидали reader типа *kafka.Reader, получили %T", c.reader)
	}
	const want = "127.0.0.1:1,127.0.0.1:2"
	if got := strings.Join(r.Config().Brokers, ","); got != want {
		t.Errorf("ожидали Brokers=%q, получили %q", want, got)
	}
}
