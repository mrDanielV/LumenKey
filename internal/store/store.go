// Package store предоставляет хранилище статусов задач.
package store

import "sync"

// TaskStore — интерфейс хранилища статусов задач.
type TaskStore interface {
	// SetStatus сохраняет статус задачи.
	SetStatus(taskID string, status string, data string, errMsg string)
	// GetStatus возвращает статус задачи. exists == false, если задачи нет.
	GetStatus(taskID string) (status string, data string, errMsg string, exists bool)
}

// taskState — внутреннее представление записи о задаче.
type taskState struct {
	status string
	data   string
	errMsg string
}

// memoryStore — in-memory реализация TaskStore.
type memoryStore struct {
	mu    sync.RWMutex
	tasks map[string]taskState
}

// NewMemoryStore создаёт in-memory хранилище задач.
func NewMemoryStore() TaskStore {
	return &memoryStore{
		tasks: make(map[string]taskState),
	}
}

// SetStatus сохраняет статус задачи.
func (s *memoryStore) SetStatus(taskID string, status string, data string, errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[taskID] = taskState{status: status, data: data, errMsg: errMsg}
}

// GetStatus возвращает статус задачи.
func (s *memoryStore) GetStatus(taskID string) (status string, data string, errMsg string, exists bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.tasks[taskID]
	if !ok {
		return "", "", "", false
	}
	return st.status, st.data, st.errMsg, true
}
