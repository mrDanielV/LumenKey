// Package worker_test содержит тесты воркера, обрабатывающего задачи.
package worker_test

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

	"lumenkey/internal/store"
	"lumenkey/internal/worker"
)

// testWriteTimeout — таймаут записи статуса в хранилище для тестов
// (в проде берётся из redis.write_timeout_seconds).
const testWriteTimeout = 3 * time.Second

// recordingStore — хранилище-шпион: запоминает задачи и состояние контекста,
// с которым воркер пришёл на запись.
type recordingStore struct {
	mu          sync.Mutex
	tasks       map[string]store.Task
	ctxErr      error
	hasDeadline bool
	timeLeft    time.Duration
}

// newRecordingStore создаёт пустое хранилище-шпион.
func newRecordingStore() *recordingStore {
	return &recordingStore{tasks: make(map[string]store.Task)}
}

// Set сохраняет задачу и фиксирует ctx.Err() и дедлайн контекста на момент записи.
func (s *recordingStore) Set(ctx context.Context, taskID string, task store.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[taskID] = task
	s.ctxErr = ctx.Err()
	if deadline, ok := ctx.Deadline(); ok {
		s.hasDeadline = true
		s.timeLeft = time.Until(deadline)
	}
	return nil
}

// Get возвращает сохранённую задачу.
func (s *recordingStore) Get(_ context.Context, taskID string) (store.Task, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[taskID]
	return task, ok, nil
}

// Close ничего не делает.
func (s *recordingStore) Close() error { return nil }

// last возвращает последнюю записанную задачу и ctx.Err() на момент её записи.
func (s *recordingStore) last(taskID string) (store.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tasks[taskID], s.ctxErr
}

// lastWriteDeadline сообщает, был ли у контекста записи дедлайн и сколько до него оставалось.
func (s *recordingStore) lastWriteDeadline() (bool, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasDeadline, s.timeLeft
}

// assertWriteTimeout проверяет, что статус писали с дедлайном из настроек воркера.
func assertWriteTimeout(t *testing.T, st *recordingStore) {
	t.Helper()

	hasDeadline, timeLeft := st.lastWriteDeadline()
	if !hasDeadline {
		t.Fatalf("ожидали дедлайн у контекста записи статуса, получили его отсутствие")
	}
	if timeLeft <= 0 || timeLeft > testWriteTimeout {
		t.Errorf("ожидали остаток таймаута записи в пределах (0, %v], получили %v", testWriteTimeout, timeLeft)
	}
}

// newDeepSeekMock поднимает мок DeepSeek API с переданным хендлером.
func newDeepSeekMock(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// TestProcess_Done — успешный ответ DeepSeek сохраняется как status=done с data.
func TestProcess_Done(t *testing.T) {
	var gotAuth, gotModel string
	srv := newDeepSeekMock(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		var body struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotModel = body.Model

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"привет"}}]}`))
	})

	st := newRecordingStore()
	w := worker.NewWorker(st, 2*time.Second, testWriteTimeout)
	w.Process("task-1", "скажи привет", "test-key", "deepseek-chat", srv.URL)

	task, ctxErr := st.last("task-1")
	if task.Status != "done" {
		t.Fatalf("ожидали Status=done, получили %q (Error=%q)", task.Status, task.Error)
	}
	if task.Data != "привет" {
		t.Errorf("ожидали Data=%q, получили %q", "привет", task.Data)
	}
	if task.Error != "" {
		t.Errorf("ожидали пустой Error, получили %q", task.Error)
	}
	if ctxErr != nil {
		t.Errorf("ожидали живой контекст при записи статуса, получили %v", ctxErr)
	}
	assertWriteTimeout(t, st)
	if gotAuth != "Bearer test-key" {
		t.Errorf("ожидали Authorization=%q, получили %q", "Bearer test-key", gotAuth)
	}
	if gotModel != "deepseek-chat" {
		t.Errorf("ожидали model=deepseek-chat, получили %q", gotModel)
	}
}

// TestProcess_TimeoutSavesError — главный тест шага: если DeepSeek не уложился
// в таймаут, статус error всё равно записывается, причём с живым контекстом
// (собственный таймаут записи, не таймаут DeepSeek).
func TestProcess_TimeoutSavesError(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Держим запрос, пока тест не отпустит его в cleanup.
		<-release
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})

	st := newRecordingStore()
	w := worker.NewWorker(st, 30*time.Millisecond, testWriteTimeout)
	w.Process("task-1", "долгий запрос", "test-key", "deepseek-chat", srv.URL)

	task, ctxErr := st.last("task-1")
	if task.Status != "error" {
		t.Fatalf("ожидали Status=error после таймаута, получили %q", task.Status)
	}
	if task.Error == "" {
		t.Errorf("ожидали непустой Error после таймаута, получили пустую строку")
	}
	if task.Data != "" {
		t.Errorf("ожидали пустой Data при ошибке, получили %q", task.Data)
	}
	// Ключевая проверка: контекст записи не был отменён таймаутом DeepSeek.
	if ctxErr != nil {
		t.Errorf("ожидали живой контекст при записи статуса, получили %v", ctxErr)
	}
	assertWriteTimeout(t, st)
}

// TestProcess_NonOKStatus — не-200 от DeepSeek даёт status=error с кодом в тексте.
func TestProcess_NonOKStatus(t *testing.T) {
	srv := newDeepSeekMock(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})

	st := newRecordingStore()
	w := worker.NewWorker(st, time.Second, testWriteTimeout)
	w.Process("task-1", "промпт", "bad-key", "deepseek-chat", srv.URL)

	task, _ := st.last("task-1")
	if task.Status != "error" {
		t.Fatalf("ожидали Status=error, получили %q", task.Status)
	}
	const wantErr = "DeepSeek API error: 401"
	if task.Error != wantErr {
		t.Errorf("ожидали Error=%q, получили %q", wantErr, task.Error)
	}
}

// TestProcess_EmptyChoices — ответ без choices даёт status=error о разборе ответа.
func TestProcess_EmptyChoices(t *testing.T) {
	srv := newDeepSeekMock(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"choices":[]}`))
	})

	st := newRecordingStore()
	w := worker.NewWorker(st, time.Second, testWriteTimeout)
	w.Process("task-1", "промпт", "test-key", "deepseek-chat", srv.URL)

	task, _ := st.last("task-1")
	if task.Status != "error" {
		t.Fatalf("ожидали Status=error, получили %q", task.Status)
	}
	const wantErr = "failed to parse DeepSeek response"
	if task.Error != wantErr {
		t.Errorf("ожидали Error=%q, получили %q", wantErr, task.Error)
	}
}

// TestProcess_InvalidJSONResponse — битый JSON в ответе даёт status=error.
func TestProcess_InvalidJSONResponse(t *testing.T) {
	srv := newDeepSeekMock(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{not json`))
	})

	st := newRecordingStore()
	w := worker.NewWorker(st, time.Second, testWriteTimeout)
	w.Process("task-1", "промпт", "test-key", "deepseek-chat", srv.URL)

	task, _ := st.last("task-1")
	if task.Status != "error" {
		t.Fatalf("ожидали Status=error, получили %q", task.Status)
	}
	if !strings.Contains(task.Error, "failed to parse DeepSeek response") {
		t.Errorf("ожидали ошибку разбора ответа, получили %q", task.Error)
	}
}

// TestProcess_InvalidBaseURL — некорректный URL DeepSeek даёт status=error.
func TestProcess_InvalidBaseURL(t *testing.T) {
	st := newRecordingStore()
	w := worker.NewWorker(st, time.Second, testWriteTimeout)
	w.Process("task-1", "промпт", "test-key", "deepseek-chat", "://bad-url")

	task, _ := st.last("task-1")
	if task.Status != "error" {
		t.Fatalf("ожидали Status=error, получили %q", task.Status)
	}
	const wantErr = "failed to build request"
	if task.Error != wantErr {
		t.Errorf("ожидали Error=%q, получили %q", wantErr, task.Error)
	}
}

// failingStore — хранилище, у которого Set всегда падает (имитация
// недоступного Redis).
type failingStore struct {
	setErr error
}

// Set всегда возвращает заданную ошибку.
func (s *failingStore) Set(_ context.Context, _ string, _ store.Task) error { return s.setErr }

// Get ничего не находит.
func (s *failingStore) Get(_ context.Context, _ string) (store.Task, bool, error) {
	return store.Task{}, false, nil
}

// Close ничего не делает.
func (s *failingStore) Close() error { return nil }

// TestProcess_StoreErrorReturned — сбой записи статуса возвращается из Process,
// чтобы консюмер не коммитил сообщение Kafka (at-least-once). Ошибки DeepSeek
// при этом ошибкой вызова не считаются (см. тесты выше).
func TestProcess_StoreErrorReturned(t *testing.T) {
	srv := newDeepSeekMock(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"привет"}}]}`))
	})

	wantErr := errors.New("redis is down")
	w := worker.NewWorker(&failingStore{setErr: wantErr}, time.Second, testWriteTimeout)

	err := w.Process("task-1", "промпт", "test-key", "deepseek-chat", srv.URL)
	if err == nil {
		t.Fatalf("ожидали ошибку записи статуса, получили nil")
	}
	if !errors.Is(err, wantErr) {
		t.Errorf("ожидали ошибку %v, получили %v", wantErr, err)
	}
}
