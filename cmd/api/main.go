// Package main — точка входа HTTP API LumenKey.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"lumenkey/internal/config"
	"lumenkey/internal/producer"
	"lumenkey/internal/server"
	"lumenkey/internal/store"
)

const (
	// readTimeout ограничивает чтение запроса: тело POST /api/generate
	// (prompt + api_key) небольшое, 5 с хватает с запасом.
	readTimeout = 5 * time.Second
	// idleTimeout — сколько держим keep-alive соединение без запросов.
	idleTimeout = 60 * time.Second

	// shutdownTimeout — сколько даём активным запросам завершиться при остановке.
	shutdownTimeout = 10 * time.Second
)

func main() {
	cfg, err := config.Load("config.json")
	if err != nil {
		log.Fatalf("не удалось загрузить конфиг: %v", err)
	}

	// Хранилище статусов — Redis: API пишет pending и отдаёт статус по поллингу.
	st := store.NewRedisStore(cfg.GetRedis())
	pingCtx, cancelPing := context.WithTimeout(context.Background(), cfg.GetRedis().Timeout())
	err = st.Ping(pingCtx)
	cancelPing()
	if err != nil {
		// Без Redis API не сможет ни записать статус задачи, ни отдать его.
		_ = st.Close()
		log.Fatalf("Redis недоступен (%s): %v", cfg.GetRedis().Addr, err)
	}
	log.Printf("LumenKey API: Redis доступен (%s)", cfg.GetRedis().Addr)

	// Продюсер публикует задачи в Kafka; обработкой занимается отдельный
	// процесс воркера (cmd/worker), в API вызовов DeepSeek нет.
	pub := producer.NewKafkaProducer(cfg.GetKafka())
	router := server.NewRouter(st, pub, cfg)

	// таймаут HTTP-сервера, но он явно зависит от kafka.write_timeout_seconds:
	// writeTimeout = kafka.write_timeout_seconds + запас (7 с), не меньше 10 с
	kafkaWrite := cfg.GetKafka().WriteTimeout()
	writeTimeout := kafkaWrite + 7*time.Second
	if writeTimeout < 10*time.Second {
		writeTimeout = 10 * time.Second
	}

	addr := ":" + cfg.GetServer().Port
	srv := &http.Server{
		Addr:         addr,
		Handler:      router,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
		IdleTimeout:  idleTimeout,
	}

	// Контекст отменяется по SIGINT/SIGTERM — сигнал к graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		log.Printf("LumenKey API запускается на %s", addr)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		// Сервер не смог работать (порт занят и т.п.) — дальше жить незачем.
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("сервер остановлен: %v", err)
		}
	case <-ctx.Done():
		log.Printf("LumenKey API: получен сигнал остановки, завершаем запросы")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("LumenKey API: ошибка graceful shutdown: %v", err)
		}
	}

	// Внешние ресурсы закрываем только после остановки сервера, чтобы
	// активные запросы успели доработать с Redis и Kafka.
	if err := pub.Close(); err != nil {
		log.Printf("LumenKey API: ошибка закрытия продюсера: %v", err)
	}
	if err := st.Close(); err != nil {
		log.Printf("LumenKey API: ошибка закрытия хранилища: %v", err)
	}
	log.Printf("LumenKey API остановлен")
}
