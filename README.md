# LumenKey

UI для общения с AI на распределённой архитектуре: приём задачи (HTTP API) и её обработка
(воркер) разнесены по разным процессам и связаны через очередь Kafka, статусы задач хранятся
в Redis.

Текущий этап — **3 (Kafka + Redis)**: процессы `api` и `worker`, Kafka (топик `requests`),
Redis (`status:{task_id}`), graceful shutdown, multi-stage Docker (`--target api|worker`) и
`docker compose` со всем контуром. Фронтенд (этап 2) — React 19 + TypeScript + Vite,
Markdown-рендеринг ответов, поллинг статуса задачи.

## Быстрый старт

```bash
# 1. Собрать и запустить (api, worker, kafka, kafka-init, redis, frontend dev, frontend-prod)
docker compose up --build

# 2. Открыть в браузере
# http://localhost/chat        — prod (Nginx, порт 80)
# http://localhost:5173/chat   — dev (Vite, порт 5173)
```

В интерфейсе:

1. Вставь ключ DeepSeek API (`sk-...`).
2. Введи промпт.
3. Нажми «Отправить» — ответ появится через несколько секунд.

## Требования

- Docker Desktop (Windows/macOS) или Docker + Docker Compose (Linux).
- Ключ DeepSeek API. Получить можно на [platform.deepseek.com](https://platform.deepseek.com).

## Что внутри

- **Go 1.26** — HTTP-сервер `api` (`net/http` + `chi`, CORS `go-chi/cors`), воркер `worker`,
  Kafka-клиент `segmentio/kafka-go`, Redis-клиент `redis/go-redis/v9`.
- **Kafka** (`apache/kafka:3.9.0`, KRaft) — очередь задач: топик `requests` (3 партиции,
  RF=1, создаётся `kafka-init`), ключ сообщения = `task_id`, группа консюмера `workers`,
  доставка at-least-once (ручной коммит после обработки).
- **Redis** (`redis:7-alpine`) — статусы задач: ключ `status:{task_id}` с TTL.
- **React 19 + TypeScript + Vite** — интерфейс (`frontend/`): Tailwind CSS v4, react-router-dom,
  react-markdown + remark-gfm + rehype-highlight.
- **DeepSeek API** — внешний AI-сервис (OpenAI-совместимый формат); вызывается только воркером,
  в `api` вызовов AI API нет.
- **Docker** — multi-stage сборка бэкенда (`golang:1.26-alpine` → `alpine:3.20`, target'ы
  `api`/`worker`), фронт в dev (`node:20-alpine`, Vite) и prod (`node:20-alpine` → `nginx:alpine`).

Подробнее — в [ARCHITECTURE.md](ARCHITECTURE.md).

## Структура проекта

```text
lumenkey/
├── cmd/
│   ├── api/              # точка входа HTTP API (main.go)
│   └── worker/           # точка входа воркера: Kafka-консюмер + AI API + Redis
├── internal/
│   ├── config/           # загрузка config.json, валидация kafka/redis, геттеры
│   ├── server/           # роутер chi и хендлеры API (+ CORS)
│   ├── producer/         # MessageProducer + Kafka-реализация (Publish в requests)
│   ├── kafka/            # Consumer: чтение requests в группе workers (at-least-once)
│   ├── worker/           # Worker.Process: вызов AI API, парсинг ответа, запись статуса
│   └── store/            # TaskStore: RedisStore (status:{task_id}) + memoryStore (для тестов)
├── frontend/             # React 19 + TS + Vite
│   ├── src/
│   │   ├── pages/        # ChatPage, Login/Register/Settings (заглушки)
│   │   ├── components/chat/  # Sidebar, Header, ChatFeed, InputForm, ApiKeyInput
│   │   ├── hooks/        # useChat
│   │   └── api/          # chatApi (fetchGenerate, pollStatus)
│   ├── Dockerfile        # dev (Vite, 5173)
│   ├── Dockerfile.prod   # prod (Nginx, 80)
│   └── nginx.conf        # SPA + проксирование /api/ → api:8080
├── web/                  # (этап 1) легаси-статика index.html; React-UI её не использует
├── config.json           # конфигурация: server, ai, models, default_model, kafka, redis
├── Dockerfile            # multi-stage: builder → worker (target) → api (target, default)
└── docker-compose.yaml   # api, worker, kafka, kafka-init, redis, frontend (5173), frontend-prod (80)
```

## Как это работает (бэкенд)

1. **`api`** — `POST /api/generate`: валидация → `status:{task_id} = pending` в Redis →
   публикация `{task_id, prompt, api_key}` в Kafka (топик `requests`, ключ = `task_id`,
   синхронно с ожиданием ack) → `202 {task_id}`.
2. **`worker`** — читает `requests` в группе `workers`, вызывает AI API (`ai.timeout_seconds`),
   пишет в Redis `done` (+ `data`) или `error` (+ `error`). Оффсет коммитится только после
   успешной записи статуса (at-least-once). `api_key` и промпты не логируются.
3. **UI** — опрашивает `GET /api/status/{task_id}`, пока статус не станет `done`/`error`.
4. **Остановка** — `docker stop` → SIGTERM → graceful shutdown в обоих процессах
   (`api`: `srv.Shutdown` → закрытие продюсера и Redis; `worker`: дожидается текущего
   сообщения → закрытие reader и Redis).

## Фронтенд

Код — в `frontend/`. Логика чата: хук `useChat` (`messages`, `isLoading`, `apiKey`, `sendPrompt`),
API-клиент `chatApi` (`fetchGenerate` → `POST /api/generate`; `pollStatus` → `GET /api/status/{id}`
с интервалом 1500 мс и лимитом 40 попыток ≈60 с). Ответы ассистента рендерятся как Markdown.

```bash
cd frontend

# dev-режим (Vite, HMR) — http://localhost:5173/chat
npm install
npm run dev

# prod-сборка (статика в dist/)
npm run build
npm run preview

# тесты и линт
npm run test:run
npm run lint
```

Dev-фронт ходит на бэкенд напрямую (`http://localhost:8080`, CORS разрешён для
`http://localhost:5173`). В prod фронт раздаётся Nginx и проксирует `/api/*` на сервис `api:8080`
(один origin — CORS не задействован). Полный запуск обоих режимов — `docker compose up --build`.

## API (кратко)

- `POST /api/generate` — тело `{"prompt": "...", "api_key": "sk-..."}` → `202 {"task_id": "..."}`.
- `GET /api/status/{task_id}` — `200 {"status":"pending"}` | `{"status":"done","data":"..."}` |
  `{"status":"error","error":"..."}` | `404 {"error":"task not found"}`.

Ошибки: `400` — невалидный JSON / пустые `api_key` или `prompt`; `500` — не настроена
`default_model`, недоступны Redis или Kafka.

Полные контракты (HTTP, Kafka, Redis) и коды ошибок — в [ARCHITECTURE.md](ARCHITECTURE.md).

CORS (middleware `go-chi/cors`) разрешает origins из `config.json` → `server.cors_allowed_origins`
(для dev-фронта — `["http://localhost:5173"]`). В prod фронт и API под одним origin (Nginx), CORS не нужен.

## Разработка

```bash
# Проверки и тесты Go
go test ./...
go test -cover ./...
go vet ./...
gofmt -l .          # пусто = форматирование в порядке

# Генерация Go-кода из proto/data.proto (→ internal/pb/) — нужны protoc и protoc-gen-go[-grpc] в PATH
make proto

# Локальный запуск без Docker
# Нужны доступные Kafka и Redis: в config.json адреса kafka:29092 и redis:6379 указывают
# на docker-сеть, поэтому для запуска на хосте укажи localhost:9092 и localhost:6379
# (порты проброшены в docker-compose).
go run ./cmd/api
go run ./cmd/worker
```

## Тесты

**Бэкенд (Go):** `go test -cover ./...`

| Пакет | Покрытие |
|-------|----------|
| `internal/store` | 100% |
| `internal/server` | 100% |
| `internal/config` | 96.1% |
| `internal/worker` | 94.6% |
| `internal/kafka` | 92.3% |
| `internal/producer` | 86.7% |

Тесты этапа 3: `RedisStore` (miniredis), `KafkaProducer` (мок writer'а), `Consumer`
(мок reader'а + мок AI API), `Worker.Process` (мок AI API), валидация `kafka`/`redis`
в `config`, ошибки хранилища и очереди в хендлерах `server`. Пакеты `cmd/api` и `cmd/worker`
юнит-тестами не покрыты — проверяются сквозным сценарием в Docker.

**Фронтенд (Vitest):** 11 тестов, все проходят.

| Файл | Тестов |
|------|--------|
| `frontend/src/api/chatApi.test.ts` | 7 |
| `frontend/src/hooks/useChat.test.ts` | 4 |

```bash
cd frontend
npm run test:run     # разовый прогон Vitest
```

> Примечание: флаг `go test -race` требует CGO и недоступен на Windows без C-компилятора —
> прогоняйте его в Docker/Linux.

## Статус

- **Этап 1 (Сквозной срез)** — завершён: Go-сервис, поллинг, in-memory store.
- **Этап 2 (React UI + Docker)** — завершён: React-фронтенд, Markdown-рендеринг, CORS,
  dev/prod Docker (Vite/Nginx), тесты Vitest (11).
- **Этап 3 (Kafka + Redis)** — завершён: процессы `api` и `worker`, Kafka (топик `requests`),
  Redis (`status:{task_id}`), graceful shutdown, multi-stage Docker (`--target api|worker`),
  compose с `kafka`/`kafka-init`/`redis`, тесты Go по всем пакетам логики.
- **Этап 4+** — в планах: PostgreSQL и история диалогов, авторизация, SSE, балансировщик,
  DLQ/ретраи; code-splitting и отмена поллинга при размонтировании.

## Документация

- [ARCHITECTURE.md](ARCHITECTURE.md) — архитектура, схема модулей, поток данных, контракты
  (HTTP, Kafka, Redis), конфигурация, Docker, тесты, ограничения.
- [AGENTS.md](AGENTS.md) — инструкция для агента-кодера (правила, контракты, стек).
