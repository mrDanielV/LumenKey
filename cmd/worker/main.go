// Package main — точка входа воркера LumenKey (без HTTP).
// Воркер читает запросы из Kafka, вызывает внешний AI API и пишет статус в Redis.
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"lumenkey/internal/config"
	"lumenkey/internal/kafka"
	"lumenkey/internal/store"
	"lumenkey/internal/worker"
)

func main() {
	cfg, err := config.Load("config.json")
	if err != nil {
		log.Fatalf("не удалось загрузить конфиг: %v", err)
	}

	// Модель и её endpoint берём из конфига (default_model); без модели
	// воркер не сможет обработать ни одного сообщения.
	modelCfg, err := cfg.GetDefaultModel()
	if err != nil {
		log.Fatalf("не удалось определить модель: %v", err)
	}
	model := modelCfg.Model
	baseURL := modelCfg.BaseURL

	// Хранилище статусов — Redis: воркер переводит задачу из pending в done/error.
	st := store.NewRedisStore(cfg.GetRedis())
	pingCtx, cancelPing := context.WithTimeout(context.Background(), cfg.GetRedis().Timeout())
	err = st.Ping(pingCtx)
	cancelPing()
	if err != nil {
		// Без Redis воркер не запишет результат — обрабатывать сообщения нельзя.
		_ = st.Close()
		log.Fatalf("Redis недоступен (%s): %v", cfg.GetRedis().Addr, err)
	}
	log.Printf("LumenKey Worker: Redis доступен (%s)", cfg.GetRedis().Addr)

	// Таймаут запроса к AI API — ai.timeout_seconds; таймаут записи статуса —
	// redis.write_timeout_seconds (не зависит от таймаута AI API).
	w := worker.NewWorker(
		st,
		time.Duration(cfg.AI.TimeoutSeconds)*time.Second,
		cfg.GetRedis().WriteTimeout(),
	)

	// Консюмер читает топик requests в группе workers (at-least-once).
	// Ping Kafka при старте не делаем: kafka-go с GroupID сразу запускает
	// фоновый цикл чтения, ошибка подключения всплывёт в Run (лог + retry).
	cons := kafka.NewKafkaConsumer(cfg.GetKafka(), w, model, baseURL)

	// Контекст отменяется по SIGINT/SIGTERM — сигнал к graceful shutdown:
	// Run дожидается текущего сообщения и закрывает reader.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("LumenKey Worker запускается: topic=%s group=%s model=%s brokers=%v",
		cfg.GetKafka().Topic, cfg.GetKafka().GroupID, model, cfg.GetKafka().BootstrapServers)
	cons.Run(ctx)
	log.Printf("LumenKey Worker: получен сигнал остановки, цикл чтения завершён")

	// Run уже закрыл reader; остаётся закрыть соединение с Redis.
	if err := st.Close(); err != nil {
		log.Printf("LumenKey Worker: ошибка закрытия хранилища: %v", err)
	}
	log.Printf("LumenKey Worker остановлен")
}
