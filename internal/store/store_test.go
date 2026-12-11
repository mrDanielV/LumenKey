// Package store_test содержит тесты для пакета store.
package store_test

import (
	"testing"

	"lumenkey/internal/store"
)

// TestMemoryStore_SetAndGet — базовый тест: записали статус, прочитали, сверили.
func TestMemoryStore_SetAndGet(t *testing.T) {
	// Arrange (подготовка): создаем чистое хранилище.
	// t — это "контекст теста", через него мы сообщаем об ошибках.
	st := store.NewMemoryStore()

	// Act (действие): записываем статус.
	st.SetStatus("task-1", "done", "ответ от ИИ", "")

	// Assert (проверка): читаем и сверяем.
	status, data, errMsg, exists := st.GetStatus("task-1")

	if !exists {
		t.Fatalf("ожидали exists=true для task-1, получили false")
	}
	if status != "done" {
		t.Errorf("ожидали status=done, получили %q", status)
	}
	if data != "ответ от ИИ" {
		t.Errorf("ожидали data=%q, получили %q", "ответ от ИИ", data)
	}
	if errMsg != "" {
		t.Errorf("ожидали пустой errMsg, получили %q", errMsg)
	}
}

// TestMemoryStore_GetNonExistent — проверяем поведение для несуществующей задачи.
func TestMemoryStore_GetNonExistent(t *testing.T) {
	st := store.NewMemoryStore()

	_, _, _, exists := st.GetStatus("no-such-task")

	if exists {
		t.Errorf("ожидали exists=false для несуществующей задачи, получили true")
	}
}

// TestMemoryStore_Overwrite — проверяем, что повторный SetStatus перезаписывает данные.
func TestMemoryStore_Overwrite(t *testing.T) {
	st := store.NewMemoryStore()

	// Первая запись — как будто воркер только начал работу.
	st.SetStatus("task-1", "pending", "", "")

	// Вторая запись — как будто воркер закончил.
	st.SetStatus("task-1", "done", "готовый ответ", "")

	status, data, _, exists := st.GetStatus("task-1")
	if !exists {
		t.Fatalf("ожидали exists=true, получили false")
	}
	if status != "done" {
		t.Errorf("ожидали status=done после перезаписи, получили %q", status)
	}
	if data != "готовый ответ" {
		t.Errorf("ожидали data=%q, получили %q", "готовый ответ", data)
	}
}

// TestMemoryStore_ErrorStatus — проверяем сценарий с ошибкой.
// Воркер при ошибке DeepSeek пишет status="error" и текст в errMsg.
func TestMemoryStore_ErrorStatus(t *testing.T) {
	st := store.NewMemoryStore()

	st.SetStatus("task-1", "error", "", "DeepSeek API error: 401")

	status, data, errMsg, exists := st.GetStatus("task-1")
	if !exists {
		t.Fatalf("ожидали exists=true, получили false")
	}
	if status != "error" {
		t.Errorf("ожидали status=error, получили %q", status)
	}
	if data != "" {
		t.Errorf("ожидали пустой data при ошибке, получили %q", data)
	}
	if errMsg != "DeepSeek API error: 401" {
		t.Errorf("ожидали errMsg=%q, получили %q", "DeepSeek API error: 401", errMsg)
	}
}

// TestMemoryStore_Concurrent — проверяем, что хранилище не падает при гонке.
// Это самый важный тест: он ловит data race, если забыть mutex.
// Запускается с флагом -race (go test -race ./...), иначе гонки не детектируются.
func TestMemoryStore_Concurrent(t *testing.T) {
	st := store.NewMemoryStore()

	// Запускаем 10 горутин, каждая пишет 100 статусов.
	// Без mutex это вызовет панику "concurrent map writes".
	const goroutines = 10
	const iterations = 100

	// done — канал, через который горутины сообщают о завершении.
	// Мы поговорим о каналах подробнее, но пока просто знай:
	// это способ дождаться, пока все горутины закончат работу.
	done := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		go func(id int) {
			defer func() { done <- struct{}{} }() // сигнал "я закончил"
			for j := 0; j < iterations; j++ {
				taskID := "task-" + string(rune('a'+id)) // уникальный ID для горутины
				st.SetStatus(taskID, "pending", "", "")
				st.GetStatus(taskID)
			}
		}(i)
	}

	// Ждем, пока все горутины закончат.
	for i := 0; i < goroutines; i++ {
		<-done
	}

	// Если мы дошли до сюда без паники — тест пройден.
	// Но полноценно гонку ловит только -race.
}
