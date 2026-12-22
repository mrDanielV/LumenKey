// Package store_test содержит тесты для пакета store.
package store_test

import (
	"context"
	"testing"

	"lumenkey/internal/store"
)

// TestMemoryStore_SetAndGet — базовый тест: записали задачу, прочитали, сверили.
func TestMemoryStore_SetAndGet(t *testing.T) {
	// Arrange (подготовка): создаем чистое хранилище.
	// t — это "контекст теста", через него мы сообщаем об ошибках.
	st := store.NewMemoryStore()
	ctx := context.Background()

	// Act (действие): записываем состояние задачи.
	want := store.Task{Status: "done", Data: "ответ от ИИ"}
	if err := st.Set(ctx, "task-1", want); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при записи, получили %v", err)
	}

	// Assert (проверка): читаем и сверяем.
	got, ok, err := st.Get(ctx, "task-1")
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при чтении, получили %v", err)
	}
	if !ok {
		t.Fatalf("ожидали ok=true для task-1, получили false")
	}
	if got.Status != "done" {
		t.Errorf("ожидали Status=done, получили %q", got.Status)
	}
	if got.Data != "ответ от ИИ" {
		t.Errorf("ожидали Data=%q, получили %q", "ответ от ИИ", got.Data)
	}
	if got.Error != "" {
		t.Errorf("ожидали пустой Error, получили %q", got.Error)
	}
}

// TestMemoryStore_GetNonExistent — проверяем поведение для несуществующей задачи.
func TestMemoryStore_GetNonExistent(t *testing.T) {
	st := store.NewMemoryStore()

	_, ok, err := st.Get(context.Background(), "no-such-task")
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки, получили %v", err)
	}
	if ok {
		t.Errorf("ожидали ok=false для несуществующей задачи, получили true")
	}
}

// TestMemoryStore_Overwrite — проверяем, что повторный Set перезаписывает данные.
func TestMemoryStore_Overwrite(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()

	// Первая запись — как будто воркер только начал работу.
	if err := st.Set(ctx, "task-1", store.Task{Status: "pending"}); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при первой записи, получили %v", err)
	}

	// Вторая запись — как будто воркер закончил.
	if err := st.Set(ctx, "task-1", store.Task{Status: "done", Data: "готовый ответ"}); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при перезаписи, получили %v", err)
	}

	got, ok, err := st.Get(ctx, "task-1")
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при чтении, получили %v", err)
	}
	if !ok {
		t.Fatalf("ожидали ok=true, получили false")
	}
	if got.Status != "done" {
		t.Errorf("ожидали Status=done после перезаписи, получили %q", got.Status)
	}
	if got.Data != "готовый ответ" {
		t.Errorf("ожидали Data=%q, получили %q", "готовый ответ", got.Data)
	}
}

// TestMemoryStore_ErrorStatus — проверяем сценарий с ошибкой.
// Воркер при ошибке DeepSeek пишет Status="error" и текст в Error.
func TestMemoryStore_ErrorStatus(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()

	if err := st.Set(ctx, "task-1", store.Task{Status: "error", Error: "DeepSeek API error: 401"}); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при записи, получили %v", err)
	}

	got, ok, err := st.Get(ctx, "task-1")
	if err != nil {
		t.Fatalf("ожидали отсутствие ошибки при чтении, получили %v", err)
	}
	if !ok {
		t.Fatalf("ожидали ok=true, получили false")
	}
	if got.Status != "error" {
		t.Errorf("ожидали Status=error, получили %q", got.Status)
	}
	if got.Data != "" {
		t.Errorf("ожидали пустой Data при ошибке, получили %q", got.Data)
	}
	if got.Error != "DeepSeek API error: 401" {
		t.Errorf("ожидали Error=%q, получили %q", "DeepSeek API error: 401", got.Error)
	}
}

// TestMemoryStore_Close — после Close хранилище пусто, повторный Close безопасен.
func TestMemoryStore_Close(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()

	if err := st.Set(ctx, "task-1", store.Task{Status: "pending"}); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при записи, получили %v", err)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("ожидали отсутствие ошибки при Close, получили %v", err)
	}

	if _, ok, err := st.Get(ctx, "task-1"); err != nil || ok {
		t.Errorf("ожидали ok=false и err=nil после Close, получили ok=%v err=%v", ok, err)
	}

	// Повторный Close не должен падать.
	if err := st.Close(); err != nil {
		t.Errorf("ожидали отсутствие ошибки при повторном Close, получили %v", err)
	}
}

// TestMemoryStore_Concurrent — проверяем, что хранилище не падает при гонке.
// Это самый важный тест: он ловит data race, если забыть mutex.
// Запускается с флагом -race (go test -race ./...), иначе гонки не детектируются.
func TestMemoryStore_Concurrent(t *testing.T) {
	st := store.NewMemoryStore()
	ctx := context.Background()

	// Запускаем 10 горутин, каждая пишет 100 задач.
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
				_ = st.Set(ctx, taskID, store.Task{Status: "pending"})
				_, _, _ = st.Get(ctx, taskID)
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
