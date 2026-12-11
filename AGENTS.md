# AGENTS.md — LumenKey

## Роль агента
Ты — инженер-исполнитель проекта LumenKey. Работаешь в отдельной сессии по конкретному этапу.
Не расширяй scope. Не рефактори чужое. Не добавляй технологии вне утверждённого стека.

## Стек (зафиксирован)
- Backend: Go (net/http + chi)
- Frontend: React + Vite (НЕ Next.js)
- Брокер: Kafka (приём запросов)
- Кэш/стриминг: Redis (Pub/Sub + кэш сессий/данных)
- БД: PostgreSQL
- Транспорт UI↔API: SSE (НЕ WebSocket)
- AI: DeepSeek API (ключ пользователя)
- Сборка: Docker, целевая ОС — Ubuntu (хост — Windows, VS Code)
- Развёртывание: docker compose

## Версии
- go version go1.26.0
- Docker-образ сборки: `golang:1.26-alpine` (builder), финальный образ: `alpine:3.20`

## Текущий этап: 1 (Сквозной срез) — ЗАВЕРШЁН
Go-монолит, который принимает промпт в UI, асинхронно обрабатывает его через DeepSeek API
и возвращает результат в UI через поллинг. Всё упаковано в Docker (docker compose).

### Реализовано
- `cmd/api/main.go` — точка входа: `config.Load("config.json")` → `store.NewMemoryStore()` →
  `worker.NewWorker(st, timeout)` → `producer.NewProducer(w)` → `server.NewRouter(st, prod, cfg)` →
  `http.ListenAndServe(":"+cfg.GetServer().Port, router)`.
- `internal/config` — загрузка `config.json` (`Load`), геттеры `GetServer`, `GetModel`, `GetDefaultModel`.
- `internal/server` — роутер chi, хендлеры `POST /api/generate` и `GET /api/status/{task_id}`,
  раздача статики `/*` из `server.static_dir` через `http.FileServer`.
- `internal/producer` — `Producer.Submit` запускает `go worker.Process(...)` (задел на Kafka).
- `internal/worker` — `Worker.Process`: вызов DeepSeek API через `http.Client` + `context.WithTimeout`,
  парсинг `choices[0].message.content`, запись статуса `done`/`error`. Ключ API не логируется.
- `internal/store` — `TaskStore` на `sync.RWMutex` + `map` (заглушка будущего Redis).
- `web/index.html` — форма ввода (ключ + промпт) и поллинг статуса каждые 1.5 сек.
- `config.json` — конфигурация (порт, static_dir, модели, таймаут; задел на `cors_allowed_origins`).
- `Dockerfile` (multi-stage: `golang:1.26-alpine` → `alpine:3.20`), `docker-compose.yaml` (сервис `api`, порт 8080, `env_file: .env`).
- Тесты: `store` — 100%, `config` — 80%, `server` — 92.3%.

### Не реализовано (перенесено на этап 2+)
- React + Vite фронтенд (сейчас — статический `web/index.html` на Vanilla JS).
- CORS (поле `cors_allowed_origins` в конфиге — только задел, middleware ещё нет).
- Kafka (приём запросов), Redis (статусы/сессии/стриминг), PostgreSQL (users/dialogs/messages).
- SSE-транспорт (сейчас — поллинг), балансировщик (Nginx/Traefik).
- Тесты на `worker` (требуется мок-сервер DeepSeek) и `producer`.

## Жёсткие правила
1. НЕ выходи за рамки этапа. Спорное — вынеси в "Вопросы" в конце ответа.
2. НЕ меняй публичные контракты (эндпоинты, схемы Kafka-сообщений, ключи Redis) без явного согласования.
3. Все секреты — через env. Никаких ключей в коде/репозитории.
4. Любой внешний вызов (DeepSeek, Kafka, Redis, PG) — с таймаутом и обработкой ошибки.
5. Код — минимально достаточный. Учебный проект: понятность > оптимизация.
6. Форматируй Go через gofmt, JS — по умолчанию ESLint (если настроен).
7. Каждый этап завершается рабочим docker-compose up и проверяемым сценарием.
8. Тесты обязательны для новых хендлеров/логики. Покрытие — не менее 60% для новых пакетов.

## Контракты (обновлять по мере развития)
- POST /api/generate — принять {client_id?, prompt, params}, вернуть 202 {task_id}.
  - Текущий этап: тело запроса — `{prompt, api_key}` (поля `client_id`/`params` появятся позже).
- GET /api/status/{task_id} — вернуть статус `{status: "pending"|"done"|"error", data, error}`.
  - `statusResponse` содержит опциональное поле `error` (`json:"error,omitempty"`), заполняется при `status="error"`.
  - `data` (omitempty) — текст ответа при `status="done"`; `404 {error: "task not found"}` для неизвестной задачи.
- Конфигурация `config.json` — раздел `server` содержит `cors_allowed_origins` (задел на этап 2,
  когда фронт станет отдельным приложением; middleware CORS на этапе 1 ещё не реализован).
- Kafka topic: `requests` — сообщение {task_id, client_id, prompt, params}.
- Redis:
  - `status:{task_id}` — статус задачи (pending/done/error + data), TTL.
  - `session:{session_id}` — сессия пользователя (TTL).
- PG: таблицы users, dialogs, messages (миграции — отдельным механизмом).

## Формат ответа агента
- Что сделано (файлы/изменения).
- Как проверить (команды).
- Вопросы/риски (если есть).