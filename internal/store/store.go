// Package store предоставляет хранилище статусов задач.
package store

import (
	"context"
	"sync"
)

// Task — состояние задачи: статус, результат и текст ошибки.
type Task struct {
	Status string
	Data   string
	Error  string
}

// TaskStore — интерфейс хранилища состояний задач.
type TaskStore interface {
	// Set сохраняет состояние задачи.
	Set(ctx context.Context, taskID string, task Task) error
	// Get возвращает состояние задачи. ok == false, если задачи нет.
	Get(ctx context.Context, taskID string) (task Task, ok bool, err error)
	// Close освобождает ресурсы хранилища.
	Close() error
}

// memoryStore — in-memory реализация TaskStore.
type memoryStore struct {
	mu    sync.RWMutex
	tasks map[string]Task
}

// NewMemoryStore создаёт in-memory хранилище задач.
func NewMemoryStore() TaskStore {
	return &memoryStore{
		tasks: make(map[string]Task),
	}
}

// Set сохраняет состояние задачи.
func (s *memoryStore) Set(_ context.Context, taskID string, task Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[taskID] = task
	return nil
}

// Get возвращает состояние задачи.
func (s *memoryStore) Get(_ context.Context, taskID string) (Task, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	task, ok := s.tasks[taskID]
	if !ok {
		return Task{}, false, nil
	}
	return task, true, nil
}

// Close очищает хранилище. Внешних ресурсов у in-memory реализации нет.
func (s *memoryStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks = make(map[string]Task)
	return nil
}
