// Package main — точка входа HTTP API LumenKey.
package main

import (
	"log"
	"net/http"
	"time"

	"lumenkey/internal/config"
	"lumenkey/internal/producer"
	"lumenkey/internal/server"
	"lumenkey/internal/store"
	"lumenkey/internal/worker"
)

func main() {
	cfg, err := config.Load("config.json")
	if err != nil {
		log.Fatalf("не удалось загрузить конфиг: %v", err)
	}

	st := store.NewMemoryStore()
	w := worker.NewWorker(st, time.Duration(cfg.AI.TimeoutSeconds)*time.Second, cfg.GetRedis().WriteTimeout())
	prod := producer.NewProducer(w)
	router := server.NewRouter(st, prod, cfg)

	addr := ":" + cfg.GetServer().Port
	log.Printf("LumenKey API запускается на %s", addr)
	if err := http.ListenAndServe(addr, router); err != nil {
		log.Fatalf("сервер остановлен: %v", err)
	}
}
