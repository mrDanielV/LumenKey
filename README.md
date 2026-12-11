# LumenKey

Учебный проект: UI для AI с распределённой архитектурой в перспективе.

Текущий этап — **сквозной срез**: Go-монолит, который принимает промпт, асинхронно обрабатывает
его через DeepSeek API и возвращает результат в UI через поллинг.

## Быстрый старт

```bash
# 1. Собрать и запустить
docker compose up --build

# 2. Открыть в браузере
# http://localhost:8080
```

В интерфейсе:

1. Вставь ключ DeepSeek API (`sk-...`).
2. Введи промпт.
3. Нажми «Отправить» — ответ появится через несколько секунд.

## Требования

- Docker Desktop (Windows/macOS) или Docker + Docker Compose (Linux).
- Ключ DeepSeek API. Получить можно на [platform.deepseek.com](https://platform.deepseek.com).

## Что внутри

- **Go 1.26** — HTTP-сервер (`net/http` + `chi`).
- **Vanilla JS** — интерфейс (`web/index.html`), без React.
- **DeepSeek API** — вызов LLM (OpenAI-совместимый формат).
- **Docker** — multi-stage сборка, финальный образ на Alpine (`golang:1.26-alpine` → `alpine:3.20`).

Подробнее — в [ARCHITECTURE.md](ARCHITECTURE.md).

## Структура проекта

```text
lumenkey/
├── cmd/api/              # точка входа (main.go)
├── internal/
│   ├── config/           # загрузка config.json + геттеры
│   ├── server/           # роутер chi и хендлеры API
│   ├── producer/         # постановка задачи (задел на Kafka)
│   ├── worker/           # вызов DeepSeek API
│   └── store/            # in-memory хранилище статусов (заглушка Redis)
├── web/                  # статика (index.html)
├── config.json           # конфигурация (порт, модели, таймаут)
├── Dockerfile            # multi-stage сборка
└── docker-compose.yaml   # запуск (сервис api, порт 8080, env_file .env)
```

## API (кратко)

- `POST /api/generate` — тело `{"prompt": "...", "api_key": "sk-..."}` → `202 {"task_id": "..."}`.
- `GET /api/status/{task_id}` — `200 {"status":"pending"}` | `{"status":"done","data":"..."}` |
  `{"status":"error","error":"..."}` | `404 {"error":"task not found"}`.

Полные контракты и коды ошибок — в [ARCHITECTURE.md](ARCHITECTURE.md).

## Разработка

```bash
# Запуск без Docker
go run ./cmd/api

# Тесты
go test ./...

# Покрытие
go test -cover ./...

# Форматирование
gofmt -w .
```

## Тесты

| Пакет | Покрытие |
|-------|----------|
| `internal/store` | 100% |
| `internal/server` | 92.3% |
| `internal/config` | 80% |

Тесты на `worker` и `producer` — вне scope этапа 1 (требуют мок-сервера для DeepSeek).

> Примечание: флаг `go test -race` требует CGO и недоступен на Windows без C-компилятора —
> прогоняйте его в Docker/Linux.

## Документация

- [ARCHITECTURE.md](ARCHITECTURE.md) — архитектура, схема модулей, поток данных, контракты.
- [AGENTS.md](AGENTS.md) — инструкция для агента-кодера (правила, контракты, стек).