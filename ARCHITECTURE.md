# ARCHITECTURE.md — LumenKey

Документ описывает текущую реализацию проекта **LumenKey** (этапы 1–3): Go-бэкенд из двух
процессов (`api` + `worker`), очередь Kafka, хранилище статусов в Redis и React-фронтенд.
Разделы 1–8 — фактическое состояние; планы (PostgreSQL, авторизация, SSE, балансировщик) —
в разделе 9 «Что дальше».

---

## 1. Обзор

**LumenKey** — распределённая система: UI для общения с AI, в которой приём задачи и её
обработка разнесены по разным процессам и связаны через очередь сообщений.

| Компонент | Где | Ответственность |
|-----------|-----|-----------------|
| **api** | `cmd/api`, HTTP :8080 | Принимает `POST /api/generate`, пишет статус `pending` в Redis, публикует сообщение в Kafka, отвечает `202 {task_id}`. Отдаёт `GET /api/status/{task_id}` из Redis и раздаёт статику `web/`. **Вызовов AI API в `api` нет.** |
| **worker** | `cmd/worker`, без HTTP-порта | Консюмер Kafka (группа `workers`): читает топик `requests`, вызывает внешний AI API (DeepSeek, OpenAI-совместимый формат) и пишет результат в Redis (`done`/`error`). |
| **Kafka** | сервисы `kafka` + `kafka-init` | Транспорт задач между `api` и `worker`: at-least-once, топик `requests` (3 партиции). |
| **Redis** | сервис `redis` | Хранилище статусов задач: `status:{task_id}` с TTL. |
| **React UI** | `frontend/`, Nginx :80 (prod) / Vite :5173 (dev) | Чат-интерфейс: отправка промпта, поллинг статуса, рендер Markdown. |

**Ключевая идея этапа 3** — заменить «заглушки» этапа 1 (in-memory store и горутина вместо
очереди) на реальную инфраструктуру, не меняя HTTP-контракт: фронтенд по-прежнему работает
только с `/api/generate` и `/api/status/{task_id}`.

Всё упаковано в Docker (`docker compose up`): `api`, `worker`, `kafka`, `kafka-init`, `redis`,
а также `frontend` (dev) и `frontend-prod` (Nginx).

---

## 2. Схема модулей

```mermaid
flowchart LR
    browser["Браузер / React UI"]

    subgraph APIP["cmd/api — процесс api"]
        server["internal/server<br/>chi, хендлеры, CORS"]
        prod["internal/producer<br/>KafkaProducer"]
        stA["internal/store<br/>RedisStore"]
    end

    subgraph WORKERP["cmd/worker — процесс worker"]
        cons["internal/kafka<br/>Consumer (группа workers)"]
        wrk["internal/worker<br/>Worker.Process"]
        stW["internal/store<br/>RedisStore"]
    end

    kafka["Kafka<br/>topic requests (3 партиции)"]
    redis["Redis<br/>status:{task_id}"]
    ai["Внешний AI API<br/>(DeepSeek, OpenAI-совместимый)"]

    browser -->|"POST /api/generate"| server
    browser -->|"GET /api/status/{task_id}"| server
    server -->|"st.Set(pending)"| stA
    server -->|"pub.Publish(Message) — sync, ack"| prod
    prod -->|"JSON, key = task_id"| kafka
    kafka -->|"FetchMessage (at-least-once)"| cons
    cons -->|"Process(taskID, prompt, apiKey, model, baseURL)"| wrk
    wrk -->|"HTTP POST + Bearer api_key"| ai
    wrk -->|"st.Set(done|error)"| stW
    stA --> redis
    stW --> redis
```

Текстом (для просмотра без рендера Mermaid):

```text
процесс api (cmd/api/main.go)
  ├─ config.Load("config.json")               → *config.Config
  ├─ store.NewRedisStore(cfg.GetRedis())      → *store.RedisStore (+ Ping при старте)
  ├─ producer.NewKafkaProducer(cfg.GetKafka())→ *producer.KafkaProducer
  ├─ server.NewRouter(st, pub, cfg)           → http.Handler
  │     ├─ POST /api/generate     → st.Set(pending) → prod.Publish(Message) → 202 {task_id}
  │     ├─ GET  /api/status/{id}  → st.Get(...) → 200 / 404
  │     └─ /*                     → http.FileServer(cfg.GetServer().StaticDir)
  └─ http.Server{ReadTimeout: 5s, WriteTimeout: kafka.write_timeout_seconds + 7s (≥10s), IdleTimeout: 60s}
     graceful shutdown по SIGINT/SIGTERM: srv.Shutdown(10s) → pub.Close() → st.Close()

процесс worker (cmd/worker/main.go)
  ├─ config.Load("config.json")               → *config.Config
  ├─ cfg.GetDefaultModel()                    → model, baseURL (одна модель на все задачи)
  ├─ store.NewRedisStore(cfg.GetRedis())      → *store.RedisStore (+ Ping при старте)
  ├─ worker.NewWorker(st, ai.timeout_seconds, redis.write_timeout_seconds) → *worker.Worker
  ├─ kafka.NewKafkaConsumer(cfg.GetKafka(), w, model, baseURL)            → *kafka.Consumer
  └─ cons.Run(ctx): FetchMessage → handle → CommitMessages; выход по SIGINT/SIGTERM

Kafka: api --Publish(key=task_id, value=JSON{task_id, prompt, api_key})--> requests --> worker
worker: json.Unmarshal → w.Process(...) → POST к AI API → choices[0].message.content
        → Redis status:{task_id} = {"status":"done","data":"..."} | {"status":"error","error":"..."}
```

### Назначение пакетов

| Пакет | Файлы | Ответственность |
|-------|-------|-----------------|
| `config` | `internal/config/config.go` | Загрузка `config.json` (`Load`) с валидацией секций `kafka`/`redis`; геттеры `GetServer`, `GetModel`, `GetDefaultModel`, `GetKafka`, `GetRedis`; `RedisConfig.TTL()/Timeout()/WriteTimeout()`, `KafkaConfig.WriteTimeout()`. |
| `store` | `internal/store/store.go` | Интерфейс `TaskStore` (`Set`, `Get`, `Close`), `Task {Status, Data, Error}` и `memoryStore` — in-memory реализация для тестов. |
| `store` | `internal/store/redis.go` | `RedisStore` (рабочий `TaskStore`): `NewRedisStore(cfg)`, `NewRedisStoreWithClient` (тесты/miniredis), `Set` с TTL, `Get`, `Ping`, идемпотентный `Close`. |
| `producer` | `internal/producer/producer.go` | `Message {task_id, prompt, api_key}` и интерфейс `MessageProducer` (`Publish`, `Close`). |
| `producer` | `internal/producer/kafka.go` | `KafkaProducer` (segmentio/kafka-go): `Balancer: Hash` (ключ = `task_id`), `RequiredAcks: RequireAll`, `Async: false`, `WriteTimeout` из конфига, `AllowAutoTopicCreation: false`. |
| `kafka` | `internal/kafka/consumer.go` | `Consumer`: чтение `requests` в группе `workers`, ручной коммит (at-least-once), отбрасывание битого JSON, retry при ошибке `FetchMessage`, graceful shutdown по `ctx`, идемпотентный `Close`. |
| `worker` | `internal/worker/worker.go` | `Worker.Process(taskID, prompt, apiKey, model, baseURL) error`: HTTP-вызов AI API с таймаутом `ai.timeout_seconds`, парсинг `choices[0].message.content`, запись статуса `done`/`error` с таймаутом `redis.write_timeout_seconds`. |
| `server` | `internal/server/server.go` | `NewRouter(st, prod, cfg)`: CORS (`go-chi/cors`), `middleware.Logger`, `handleGenerate`, `handleStatus`, раздача статики. |

---

## 3. Поток данных (пошагово)

1. **UI → API.** Браузер шлёт `POST /api/generate` с телом `{"prompt": "...", "api_key": "sk-..."}`
   (React-клиент `fetchGenerate` или напрямую `curl`).

2. **`handleGenerate` (`internal/server`).**
   - Декодирует JSON; пустые `api_key`/`prompt` → `400`.
   - Проверяет `cfg.GetDefaultModel()`: без модели задача необработаема → `500`.
   - `taskID := uuid.New().String()`.
   - `st.Set(r.Context(), taskID, Task{Status: "pending"})` — при ошибке Redis `500`,
     сообщение в Kafka не публикуется.
   - `prod.Publish(pubCtx, Message{TaskID, Prompt, APIKey})`, где
     `pubCtx = context.WithTimeout(context.WithoutCancel(r.Context()), kafka.write_timeout_seconds)`;
     публикация синхронная (ждём ack брокера, `Async: false`), ошибка → `500`.
   - `202 Accepted` + `{"task_id": "..."}`.

3. **Kafka.** Продюсер пишет сообщение в топик `requests` с ключом `task_id`
   (`Balancer: Hash` → все сообщения задачи попадают в одну партицию). Топик создаёт
   сервис `kafka-init` (он же применяет retention: 1 час / 1 ГБ на партицию), продюсер его не
   создаёт (`AllowAutoTopicCreation: false`).

4. **Worker (`internal/kafka` + `internal/worker`).**
   - `Consumer.Run` в цикле вызывает `FetchMessage(ctx)` (группа `workers`, `MaxWait` 1 с,
     `StartOffset: FirstOffset`, `CommitInterval: 0` — ручной коммит).
   - `handle`: `json.Unmarshal` в `producer.Message`.
     - битый JSON → лог и коммит (сообщение отбрасывается, чтобы не зацикливать чтение);
     - `w.Process(m.TaskID, m.Prompt, m.APIKey, c.model, c.baseURL)`:
       - `ctx = context.WithTimeout(ai.timeout_seconds)`; `POST baseURL` с заголовками
         `Content-Type: application/json`, `Authorization: Bearer <api_key>`,
         тело `{model, messages:[{role:"user", content:prompt}]}`;
       - сеть/таймаут → статус `error` с текстом ошибки;
       - статус ответа ≠ 200 → статус `error`, текст `AI API error: <code>`;
       - разбор `choices[0].message.content` → статус `done` с `data`;
       - ошибка разбора / пустые `choices` → статус `error`, текст `failed to parse AI response`;
       - запись статуса идёт с `context.WithoutCancel(ctx)` и таймаутом `redis.write_timeout_seconds`,
         поэтому финальный статус пишется даже после таймаута AI API;
       - `api_key` и промпт **не логируются**.
     - `Process` вернул ошибку (только сбой записи статуса в Redis) → оффсет **не** коммитится,
       сообщение будет перечитано (at-least-once);
     - успех → `CommitMessages(ctx, msg)`; при отменённом `ctx` коммит пропускается.

5. **UI поллинг.** Браузер каждые **1.5 сек** шлёт `GET /api/status/{task_id}`:
   - `200 {"status":"pending"}` — ждём дальше (спиннер);
   - `200 {"status":"done","data":"..."}` — ответ AI;
   - `200 {"status":"error","error":"..."}` — текст ошибки;
   - `404 {"error":"task not found"}` — задачи нет (неизвестный id или истёк TTL в Redis).

6. **Graceful shutdown.** `docker stop` → SIGTERM → `signal.NotifyContext`:
   - `api`: `srv.Shutdown` (до 10 с на активные запросы) → `pub.Close()` → `st.Close()`;
   - `worker`: отмена `ctx` → `Run` дожидается обработки текущего сообщения (коммит при
     отменённом `ctx` не делается — сообщение перечитается после рестарта) → `Close` reader →
     `st.Close()`.
   Оба процесса завершаются с кодом 0; Dockerfile использует exec-форму `CMD`, поэтому
   SIGTERM приходит в процесс (PID 1).

---

## 3.1. Фронтенд (этап 2)

Чат-интерфейс на **React 19 + TypeScript + Vite 8 + Tailwind CSS v4** (`frontend/`).
Отдельное приложение; с бэкендом общается по HTTP (`/api/generate`, `/api/status/{task_id}`),
а обработку задачи выполняет связка `api` → Kafka → `worker` → AI API → Redis.

### Поток данных (фронт)

```mermaid
flowchart TD
    InputForm["InputForm (textarea + ApiKeyInput)"]
    useChat["useChat (messages, isLoading, apiKey, sendPrompt)"]
    chatApi["chatApi (fetchGenerate, pollStatus)"]
    goApi["Go API (api:8080 /api/*)"]
    backend["Kafka → worker → AI API → Redis"]
    ChatFeed["ChatFeed (сообщения + Markdown)"]

    InputForm -->|"sendPrompt(prompt)"| useChat
    useChat -->|"fetchGenerate → task_id"| chatApi
    useChat -->|"pollStatus(taskId)"| chatApi
    chatApi -->|"POST /api/generate, GET /api/status/{task_id}"| goApi
    goApi -->|"async"| backend
    goApi -->|"status done → data / error"| chatApi
    chatApi -->|"StatusResponse"| useChat
    useChat -->|"messages, isLoading"| ChatFeed
```

Текстом:

```text
InputForm ──sendPrompt──▶ useChat ──fetchGenerate──▶ chatApi ──POST /api/generate──▶ Go API (202 task_id)
                            │                        │
                            │                        └─pollStatus (1500 мс, ≤40 попыток)─▶ GET /api/status/{task_id} ─▶ Go API
                            │◀──────────── StatusResponse (status, data?, error?) ───────────┘
                            └─ messages, isLoading ─▶ ChatFeed (рендер Markdown ответа ассистента)
```

### Структура папок фронтенда

```text
frontend/
├── index.html                     # HTML-точка входа (Vite)
├── package.json                   # зависимости, скрипты (dev/build/lint/test)
├── vite.config.ts                 # плагины react + tailwind, server (host 0.0.0.0, 5173, polling), test (jsdom)
├── Dockerfile                     # dev-образ (node:20-alpine, Vite на 5173)
├── Dockerfile.prod                # prod-образ (node:20-alpine builder → nginx:alpine)
├── nginx.conf                     # конфиг Nginx: SPA try_files + проксирование /api/ → api:8080
├── public/                        # статика (favicon.svg, icons.svg)
└── src/
    ├── main.tsx                   # BrowserRouter + Routes (/, /chat, /login, /register, /settings)
    ├── index.css                  # Tailwind v4 (@import) + тема highlight.js
    ├── vitest.setup.ts            # подключение jest-dom матчеров
    ├── pages/
    │   ├── ChatPage.tsx           # компоновка: Sidebar + Header + ChatFeed + InputForm
    │   ├── LoginPage.tsx          # заглушка
    │   ├── RegisterPage.tsx       # заглушка
    │   └── SettingsPage.tsx       # заглушка
    ├── components/chat/
    │   ├── Sidebar.tsx            # боковая панель (чаты)
    │   ├── Header.tsx             # верхняя панель
    │   ├── ChatFeed.tsx           # лента сообщений: user/assistant/system, «Думаю...», автоскролл, Markdown
    │   ├── InputForm.tsx          # textarea (автоувеличение ≤150px) + ApiKeyInput; Enter/Shift+Enter
    │   └── ApiKeyInput.tsx        # password-поле ключа с переключателем видимости («глазок»)
    ├── hooks/
    │   ├── useChat.ts             # состояния чата + sendPrompt
    │   └── useChat.test.ts        # 4 теста (пустой ключ, успех, ошибка сети, таймаут поллинга)
    └── api/
        ├── chatApi.ts             # fetchGenerate + pollStatus
        └── chatApi.test.ts        # 7 тестов (успех/ошибки/поллинг/таймаут)
```

### Ключевые модули фронтенда

| Модуль | Файл | Ответственность |
|--------|------|-----------------|
| API-клиент | `src/api/chatApi.ts` | `fetchGenerate(prompt, apiKey)` → `task_id`; `pollStatus(taskId, onUpdate?)` — опрос статуса до `done`/`error`. |
| Хук чата | `src/hooks/useChat.ts` | `messages`, `isLoading`, `apiKey`, `setApiKey`, `sendPrompt`; оркестрация `fetchGenerate` → `pollStatus`. |
| Лента | `src/components/chat/ChatFeed.tsx` | Рендер сообщений, индикатор «Думаю...», автоскролл, Markdown ответов ассистента. |
| Ввод | `src/components/chat/InputForm.tsx` | Автоувеличивающийся textarea, отправка по Enter/клику, выбор ключа через `ApiKeyInput`. |

- **`fetchGenerate(prompt, apiKey)`** — `POST ${API_URL}/api/generate`, тело `{prompt, api_key}`,
  возвращает `task_id`. На не-2xx бросает `Error` с текстом `error` из ответа.
- **`pollStatus(taskId, onUpdate?)`** — цикл `for` с `await` + задержкой **1500 мс**, лимит
  **40 попыток (~60 с)**; резолвится при `done`/`error`, по превышении лимита —
  `Error('Polling timeout: task did not complete in time')`. Не-2xx (в т.ч. 404) → `throw`.
  Таймаут поллинга (60 с) согласован с TTL статуса в Redis (3600 с) и таймаутом AI API (30 с).
- **`API_URL`**: `VITE_API_URL === undefined` → `http://localhost:8080` (dev);
  `""` → относительные `/api/...` (prod за Nginx); иначе — как задано.
- **`useChat.sendPrompt(prompt)`**: пустой ключ → системное сообщение «Введите API-ключ»;
  иначе добавляет сообщение пользователя, `isLoading=true`, `fetchGenerate` → `pollStatus`;
  `done` → сообщение ассистента с `data`; `error`/таймаут/сеть → системное сообщение;
  в `finally` `isLoading=false`. Ключ в `localStorage` **не** сохраняется.
- **Markdown-рендеринг**: ответы ассистента рендерятся через `react-markdown` с плагинами
  `remark-gfm` и `rehype-highlight` (блоки кода подсвечиваются, тема `github.css`), внутри `prose`.
- **Автоскролл**: `ChatFeed` держит `useRef` на «хвост» ленты и вызывает `scrollIntoView({behavior:'smooth'})`
  при изменении `messages`/`isLoading`.

### CORS на бэкенде

В `internal/server` подключён middleware `github.com/go-chi/cors`: `AllowedOrigins` берётся
из `config.json` (`server.cors_allowed_origins`, для dev — `["http://localhost:5173"]`),
методы `GET/POST/OPTIONS`, заголовки `Accept/Content-Type`. В prod фронт и API под одним
origin (Nginx), поэтому CORS фактически не задействован, но middleware остаётся.

---

## 4. Структура папок

```text
LumenKey/
├── cmd/
│   ├── api/
│   │   └── main.go            # Точка входа API: config → RedisStore (Ping) → KafkaProducer → server → graceful shutdown
│   └── worker/
│       └── main.go            # Точка входа воркера: config → модели → RedisStore (Ping) → Worker → Consumer.Run
├── internal/
│   ├── config/
│   │   ├── config.go          # Config (server, ai, models, default_model, kafka, redis); Load + валидация + геттеры
│   │   └── config_test.go     # Тесты пакета config (96.1%)
│   ├── kafka/
│   │   ├── consumer.go        # Consumer: чтение requests (группа workers), ручной коммит, graceful shutdown
│   │   └── consumer_test.go   # Тесты консюмера на моках reader'а и AI API (92.3%)
│   ├── producer/
│   │   ├── producer.go        # Message + интерфейс MessageProducer
│   │   ├── kafka.go           # KafkaProducer (kafka-go): Publish в requests, key = task_id
│   │   └── kafka_test.go      # Тесты KafkaProducer на мок-writer'е (86.7%)
│   ├── server/
│   │   ├── server.go          # NewRouter (chi), handleGenerate, handleStatus, writeJSON, CORS
│   │   └── server_test.go     # Тесты хендлеров через httptest (100%)
│   ├── store/
│   │   ├── store.go           # TaskStore, Task, memoryStore (для тестов)
│   │   ├── redis.go           # RedisStore: status:{task_id}, TTL, Ping, идемпотентный Close
│   │   ├── store_test.go      # Тесты memoryStore (входит в 100% пакета)
│   │   ├── redis_test.go      # Тесты RedisStore через miniredis
│   │   └── redis_internal_test.go  # Тест применения настроек (NewRedisStore)
│   └── worker/
│       ├── worker.go          # Worker.Process: вызов AI API (context.WithTimeout), парсинг, запись статуса
│       └── worker_test.go     # Тесты Process на мок-сервере AI API (94.6%)
├── frontend/                  # React-фронтенд (этап 2): см. раздел 3.1
│   ├── Dockerfile             # dev-образ (Vite на 5173)
│   ├── Dockerfile.prod        # prod-образ (Nginx на 80)
│   └── nginx.conf             # SPA try_files + проксирование /api/ → api:8080
├── web/
│   └── index.html             # (этап 1) легаси-страница на Vanilla JS; отдаётся API по /*, React-UI её не использует
├── config.json                # Конфигурация: server, ai, models, default_model, kafka, redis
├── Dockerfile                 # Multi-stage: builder → worker (target) → api (target, default)
├── docker-compose.yaml        # Сервисы api, worker, kafka, kafka-init, redis, frontend, frontend-prod
├── .dockerignore              # Исключения контекста сборки (frontend/, .git, .env, тесты)
├── .gitignore                 # Исключения git (секреты, артефакты)
├── go.mod / go.sum            # Модуль lumenkey и зависимости
├── AGENTS.md                  # Правила работы агента, стек, контракты, статус этапов
├── ARCHITECTURE.md            # Этот документ
└── README.md                  # Краткое описание проекта
```

---

## 5. Контракты

HTTP-контракт с этапа 1 не изменился; на этапе 3 к нему добавились внутренние ошибки
хранилища/очереди (`500`) и появились контракты Kafka и Redis.

### 5.1. POST /api/generate

Принять задачу на генерацию.

- **Запрос:** `Content-Type: application/json`
  ```json
  { "prompt": "string", "api_key": "string" }
  ```
- **Успех:** `202 Accepted`
  ```json
  { "task_id": "uuid" }
  ```
- **Ошибки:**
  - `400 Bad Request` — `{"error":"invalid json"}` / `{"error":"api_key is required"}` /
    `{"error":"prompt is required"}`.
  - `500 Internal Server Error` — `{"error":"default model is not configured"}` (конфиг без
    `default_model`), `{"error":"failed to save task status"}` (Redis недоступен при записи
    `pending`), `{"error":"failed to publish task"}` (Kafka не подтвердила сообщение).
- **Порядок действий:** валидация → проверка `default_model` → `Set(pending)` → `Publish`
  → `202`. Статус `pending` всегда записывается раньше публикации: получив сообщение, воркер
  обязан найти запись о задаче.

### 5.2. GET /api/status/{task_id}

Получить статус задачи.

- **Успех:** `200 OK`
  ```json
  { "status": "pending" }
  { "status": "done",  "data": "текст ответа" }
  { "status": "error", "error": "AI API error: 401" }
  ```
  (поле `data` — только при `done`; поле `error` — только при `error`; оба `omitempty`).
- **Не найдено:** `404 Not Found`
  ```json
  { "error": "task not found" }
  ```
- **Ошибка хранилища:** `500 Internal Server Error`
  ```json
  { "error": "failed to load task status" }
  ```

Формат `statusResponse` (сервер):

```go
type statusResponse struct {
    Status string  `json:"status"`
    Data   *string `json:"data,omitempty"`
    Error  string  `json:"error,omitempty"`
}
```

### 5.3. Kafka

| Параметр | Значение |
|----------|----------|
| Топик | `requests` (создаёт `kafka-init`, `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`) |
| Партиции / replication factor | `3` / `1` (из `kafka.partitions`, `kafka.replication_factor`) |
| Ключ сообщения | `task_id` (`Balancer: Hash` → все сообщения задачи в одну партицию) |
| Группа консюмера | `workers` (`kafka.group_id`) |
| Гарантия доставки | at-least-once: ручной коммит (`CommitInterval: 0`) только после успешной обработки |
| Продюсер | `RequiredAcks: RequireAll`, `Async: false` (синхронно ждём ack), `WriteTimeout: kafka.write_timeout_seconds` |
| Retention | `retention.ms` = `kafka.retention_ms` (`3600000` — 1 час), `retention.bytes` = `kafka.retention_bytes` (`1073741824` — 1 ГБ на партицию); применяет `kafka-init`, синхронно с TTL статуса в Redis |

Значение сообщения — JSON (`producer.Message`):

```json
{ "task_id": "uuid", "prompt": "string", "api_key": "string" }
```

- `api_key` передаётся в сообщении в открытом виде — **временно, до этапа 5**
  (хранение ключей пользователей/авторизация). В логи не попадает.
- Сообщение с невалидным JSON логируется и коммитится (отбрасывается), чтобы не зацикливать чтение.
- Если обработка не завершилась записью статуса (сбой Redis), оффсет не коммитится и сообщение
  перечитывается брокером.

### 5.4. Redis

| Параметр | Значение |
|----------|----------|
| Ключ | `status:{task_id}` |
| Значение | JSON `{"status": "...", "data": "...", "error": "..."}` (`data`/`error` — `omitempty`) |
| TTL | `redis.ttl_seconds` (3600 с) |
| Кто пишет | `pending` — `api`; `done`/`error` — `worker` |
| Кто читает | `api` (`GET /api/status/{task_id}`) |
| Таймауты | `redis.timeout_seconds` (dial/read/write клиента), `redis.write_timeout_seconds` (запись статуса воркером) |

Пример значения:

```json
{ "status": "error", "error": "AI API error: 401" }
```

Отсутствие ключа (`redis.Nil`) трактуется как «задача не найдена» → `404` в HTTP API.
При старте оба процесса делают `PING` (`RedisStore.Ping`) и завершаются с ошибкой, если Redis
недоступен.

---

## 6. Конфигурация (config.json)

Файл в корне проекта, читается `config.Load("config.json")` при старте `api` и `worker`
(в образах — `/app/config.json`, `WORKDIR /app`). При ошибке загрузки/валидации процесс
завершается (`log.Fatalf`).

| Поле | Тип | Назначение |
|------|-----|-----------|
| `server.port` | string | Порт HTTP-сервера API (`ListenAndServe(":"+port)`). `"8080"`. |
| `server.static_dir` | string | Каталог статики для `http.FileServer` (`/` → `index.html`). `"web"`. Легаси-UI этапа 1. |
| `server.cors_allowed_origins` | []string | Origins для CORS-middleware (`go-chi/cors`). Для dev-фронта — `["http://localhost:5173"]`. |
| `ai.timeout_seconds` | int | Таймаут запроса к AI API в воркере (`context.WithTimeout`). `30`. |
| `models[]` | array | Список моделей: `model` (имя для поля `model` в запросе) и `base_url` (endpoint AI API). `deepseek-chat`, `deepseek-coder`, `https://api.deepseek.com/chat/completions`. |
| `default_model` | string | Модель по умолчанию: её берёт воркер (`GetDefaultModel`), её наличие проверяет API. `"deepseek-chat"`. |
| `kafka.bootstrap_servers` | []string | Адреса брокеров. В compose — `["kafka:29092"]`. |
| `kafka.topic` | string | Топик с запросами. `"requests"`. |
| `kafka.partitions` | int | Число партиций (использует `kafka-init` при создании топика). `3`. |
| `kafka.replication_factor` | int | Фактор репликации (использует `kafka-init`). `1`. |
| `kafka.group_id` | string | Группа консюмера воркера. `"workers"`. |
| `kafka.write_timeout_seconds` | int | Таймаут публикации (ожидание ack брокера) в продюсере и в `handleGenerate`. `3`. |
| `kafka.retention_ms` | int64 | Время хранения сообщений в топике (`retention.ms`), миллисекунды. Применяет `kafka-init` (`kafka-configs.sh --alter`). `3600000` (1 час) — синхронно с `redis.ttl_seconds`. |
| `kafka.retention_bytes` | int64 | Предельный размер партиции топика (`retention.bytes`), байты. Применяет `kafka-init`. `1073741824` (1 ГБ на партицию). |
| `redis.addr` | string | Адрес Redis. В compose — `"redis:6379"`. |
| `redis.ttl_seconds` | int | TTL ключей `status:{task_id}`. `3600`. |
| `redis.timeout_seconds` | int | Таймаут сетевых операций клиента Redis (dial/read/write) и `Ping` при старте. `3`. |
| `redis.write_timeout_seconds` | int | Таймаут записи статуса воркером (не зависит от таймаута AI API). `5`. |

**Валидация (`Config.validate`)** проверяет только секции `kafka` и `redis`: обязательные
поля не пустые (`bootstrap_servers` — непустой список непустых строк, `topic`, `group_id`,
`addr`), числа положительные (`partitions`, `replication_factor`, `write_timeout_seconds`,
`retention_ms`, `retention_bytes`, `ttl_seconds`, `timeout_seconds`). Ошибка → `validate config "...": ...` и остановка процесса.

Пример структуры:

```json
{
  "server": { "port": "8080", "static_dir": "web", "cors_allowed_origins": ["http://localhost:5173"] },
  "ai": { "timeout_seconds": 30 },
  "models": [
    { "model": "deepseek-chat",  "base_url": "https://api.deepseek.com/chat/completions" },
    { "model": "deepseek-coder", "base_url": "https://api.deepseek.com/chat/completions" }
  ],
  "default_model": "deepseek-chat",
  "kafka": {
    "bootstrap_servers": ["kafka:29092"],
    "topic": "requests",
    "partitions": 3,
    "replication_factor": 1,
    "group_id": "workers",
    "write_timeout_seconds": 3,
    "retention_ms": 3600000,
    "retention_bytes": 1073741824
  },
  "redis": {
    "addr": "redis:6379",
    "ttl_seconds": 3600,
    "timeout_seconds": 3,
    "write_timeout_seconds": 5
  }
}
```

> Секретов в `config.json` нет: API-ключ пользователь присылает в теле запроса, он едет
> в Kafka-сообщении и живёт только в памяти воркера (не логируется, не пишется на диск).

---

## 7. Docker

### 7.1. Dockerfile (multi-stage, два target'а)

| Stage | Базовый образ | Что делает |
|-------|---------------|-----------|
| `builder` | `golang:1.26-alpine` | `COPY go.mod go.sum` → `go mod download` → `COPY . .` → `CGO_ENABLED=0 GOOS=linux go build` обоих бинарей: `/build/api` (`./cmd/api`) и `/build/worker` (`./cmd/worker`) |
| `worker` | `alpine:3.20` | `/app/worker`, `/app/config.json`; без `web/` и без `EXPOSE`; `CMD ["/app/worker"]` |
| `api` | `alpine:3.20` | `/app/api`, `/app/web/`, `/app/config.json`; `EXPOSE 8080`; `CMD ["/app/api"]` |

- Порядок stage'ов: `worker` объявлен **перед** `api`, поэтому `api` — последний stage и
  **default target** для `docker build .` (без `--target` собирается образ API). Compose
  указывает `target` явно (`api` / `worker`).
- `CMD` в exec-форме: SIGTERM от `docker stop` приходит в процесс (PID 1), оба бинаря
  корректно завершаются по graceful shutdown.
- CA-сертификаты для HTTPS к AI API уже есть в `alpine:3.20`
  (`/etc/ssl/certs/ca-certificates.crt`) — `apk add` не требуется.
- `.dockerignore` исключает `frontend/`, `.git`, тесты, `.env` — контекст сборки ~100 кБ.
- Образы запускаются от root (см. ограничения).

### 7.2. docker-compose.yaml

| Сервис | Образ / сборка | Порты | Назначение |
|--------|----------------|-------|-----------|
| `api` | `build: {context: ., target: api}` | `8080:8080` | HTTP API (`lumenkey-api`), `env_file: .env` |
| `worker` | `build: {context: ., target: worker}` | — | Консюмер Kafka (`lumenkey-worker`), без healthcheck (нет HTTP-порта) |
| `kafka` | `apache/kafka:3.9.0` (KRaft, один узел broker+controller) | `9092:9092` (хост), `kafka:29092` (внутри сети) | Брокер; `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`; healthcheck `kafka-broker-api-versions.sh` |
| `kafka-init` | `apache/kafka:3.9.0` | — | `kafka-topics.sh --create --if-not-exists --topic requests --partitions 3 --replication-factor 1`, затем `kafka-configs.sh --alter --add-config retention.ms=3600000,retention.bytes=1073741824` (идемпотентно, обновляет и уже существующий топик), `restart: "no"` |
| `redis` | `redis:7-alpine` | `6379:6379` | Хранилище статусов; healthcheck `redis-cli ping` |
| `frontend` | `build: ./frontend` (dev) | `5173:5173` | Vite dev-сервер с HMR, volume `./frontend:/app` |
| `frontend-prod` | `build: {context: ./frontend, dockerfile: Dockerfile.prod}` | `80:80` | Nginx: статика + прокси `/api/` → `api:8080` |

- `api` и `worker` имеют одинаковый `depends_on`:
  `kafka: service_healthy`, `redis: service_healthy`, `kafka-init: service_completed_successfully`
  — стартуют только когда брокер и Redis здоровы, а топик создан.
- `restart: unless-stopped` у long-running сервисов; `kafka-init` — одноразовый.
- `frontend-prod` зависит от `api` (проксирует в него `/api/`).

### 7.3. Фронтенд: dev-режим (Vite)

`frontend/Dockerfile`:
1. `node:20-alpine`, `WORKDIR /app`, `COPY package*.json`, `npm ci`.
2. `COPY . .`, `EXPOSE 5173`, `CMD ["npm","run","dev","--","--host","0.0.0.0"]`.
3. `vite.config.ts`: `server { host: '0.0.0.0', port: 5173, watch: { usePolling: true } }`
   (polling — для hot-reload на Windows-хосте).
4. Фронт доступен на `http://localhost:5173/chat`, ходит на бэкенд по `http://localhost:8080`
   (CORS разрешён для `http://localhost:5173`).

### 7.4. Фронтенд: prod-режим (Nginx)

`frontend/Dockerfile.prod` (multi-stage):
1. **builder** — `node:20-alpine`: `npm ci`, `COPY . .`, `ENV VITE_API_URL=` (пустой →
   same-origin запросы `/api/...`), `npm run build` → `dist/`.
2. **final** — `nginx:alpine`: `COPY --from=builder /app/dist /usr/share/nginx/html`,
   `COPY nginx.conf /etc/nginx/conf.d/default.conf`, `EXPOSE 80`,
   `CMD ["nginx","-g","daemon off;"]`.

`frontend/nginx.conf`:
- `listen 80`, `root /usr/share/nginx/html`, `index index.html`;
- `location / { try_files $uri $uri/ /index.html; }` — SPA-роутинг (обновление `/chat` не даёт 404);
- `location /api/ { proxy_pass http://api:8080; ... }` — проксирование API на сервис `api:8080`
  внутри сети Docker;
- `gzip on;` для статики.

Итог: в prod фронт доступен на `http://localhost/chat`, запросы `/api/*` идут через Nginx →
`api:8080` → Kafka → `worker` → AI API → Redis (один origin, CORS не задействован).

### 7.5. Сборка и запуск

```bash
# собрать и запустить все сервисы (api, worker, kafka, kafka-init, redis, frontend, frontend-prod)
docker compose up --build

# в фоне
docker compose up --build -d

# только бэкенд-контур без фронтенда
docker compose up --build -d api worker

# остановить
docker compose down
```

После старта:
- prod UI (Nginx): `http://localhost/chat`
- dev UI (Vite): `http://localhost:5173/chat`
- API напрямую: `http://localhost:8080`

Проверка сквозного сценария без UI:

```bash
curl -s -X POST http://localhost:8080/api/generate \
  -H "Content-Type: application/json" \
  -d '{"prompt":"2+2","api_key":"sk-..."}'
# → 202 {"task_id":"..."}

curl -s http://localhost:8080/api/status/<task_id>
# → {"status":"pending"} → {"status":"done","data":"..."} | {"status":"error","error":"..."}
```

---

## 8. Тесты

Покрытие по пакетам (`go test -cover ./...`, фактические значения):

| Пакет | Покрытие | Что проверяется |
|-------|----------|-----------------|
| `internal/store` | **100%** | `memoryStore`: Set/Get, перезапись, error-статус, Close, конкурентный доступ. `RedisStore` (miniredis): round-trip, формат ключа `status:{id}` и JSON, TTL, отсутствие ключа, недоступный Redis, битый JSON, `Ping` (успех/недоступный Redis/учёт контекста), идемпотентный `Close`, применение настроек `NewRedisStore`. |
| `internal/server` | **100%** | `POST /api/generate`: валид, без ключа, без промпта, битый JSON, нет default-модели, ошибка `Set`, ошибка `Publish`, порядок `Set` → `Publish`, таймаут публикации. `GET /api/status`: 404, 200, `done` с `data`, `error`, ошибка `Get`. Моки `TaskStore`/`MessageProducer`, `httptest`. |
| `internal/config` | **96.1%** | `Load` (валид/нет файла/битый JSON), геттеры и конвертеры (`GetModel`, `GetDefaultModel`, `GetKafka`, `GetRedis`, `TTL/Timeout/WriteTimeout`), валидация: отсутствие секций, пустые/некорректные `kafka` и `redis`. |
| `internal/worker` | **94.6%** | `Process` на мок-сервере AI API: успех (`done` + `data`), таймаут, не-200 (текст `AI API error: <code>`), пустые `choices`, невалидный JSON ответа (`failed to parse AI response`), некорректный `baseURL`, ошибка записи статуса возвращается вызывающему. |
| `internal/kafka` | **92.3%** | `Consumer.Run` на мок-reader'е: обработка сообщения и коммит, битый JSON (коммит без обработки), ошибка записи статуса (без коммита), retry при ошибке `FetchMessage`, выход по отменённому контексту, пропуск коммита при отменённом контексте, ошибка коммита не останавливает цикл, идемпотентный `Close`, применение конфига в `NewKafkaConsumer`. |
| `internal/producer` | **86.7%** | `KafkaProducer.Publish` на мок-writer'е: ключ = `task_id`, JSON-значение, ошибка записи; идемпотентный `Close`, применение конфига в `NewKafkaProducer`. |
| `cmd/api`, `cmd/worker` | 0% (нет юнит-тестов) | Точки входа проверялись сквозным сценарием в Docker (smoke + graceful shutdown). |

Тесты этапа 3: `internal/store/redis_test.go`, `internal/store/redis_internal_test.go`,
`internal/producer/kafka_test.go`, `internal/kafka/consumer_test.go`,
`internal/worker/worker_test.go`; расширены `internal/config/config_test.go` (валидация
`kafka`/`redis`) и `internal/server/server_test.go` (ошибки хранилища и очереди).

Запуск:

```bash
go test ./...            # все тесты
go test -cover ./...     # с процентом покрытия
go vet ./...
gofmt -l .               # пусто = форматирование в порядке
```

### Тесты фронтенда (этап 2)

Инструмент — **Vitest** (jsdom, `@testing-library/react`, `@testing-library/jest-dom`).
Всего **11 тестов**, все проходят:

| Файл | Тестов | Что проверяется |
|------|--------|-----------------|
| `frontend/src/api/chatApi.test.ts` | 7 | `fetchGenerate` (успех 202 → `task_id`; 401 → `Error` с текстом; сетевой сбой), `pollStatus` (pending→pending→done, pending→error, 404, таймаут за 40 попыток). Мок `fetch` + фейковые таймеры. |
| `frontend/src/hooks/useChat.test.ts` | 4 | Пустой ключ → системное сообщение (без вызова `fetchGenerate`); успех → user + assistant; ошибка сети → системное сообщение; таймаут поллинга → системное сообщение без «Ошибка сети:». `renderHook` + мок `chatApi`. |

Запуск:

```bash
cd frontend
npm run test         # watch-режим
npm run test:run     # разовый прогон
npm run build        # tsc -b + vite build
npm run lint         # oxlint
```

**Ограничение.** Флаг `-race` требует CGO. На Windows-хосте без C-компилятора он недоступен
(`-race requires cgo`). Гонки в `store` покрыты `TestMemoryStore_Concurrent`, но полноценный
`-race` прогон следует выполнять в Docker/Linux (`CGO_ENABLED=1`).

---

## 9. Известные ограничения этапа 3

- **FirstOffset на «грязном» топике.** Если у группы `workers` нет сохранённого оффсета
  (новый топик/группа, пересозданные контейнеры Kafka), консюмер читает `requests` с самого
  начала (`StartOffset: FirstOffset`), и старые сообщения обрабатываются повторно. В проде
  нужен `LastOffset` (или явная политика сброса оффсета).
- **«Отравленная» задача при недоступном Redis.** Если Redis недоступен в момент записи
  статуса, `Process` возвращает ошибку, сообщение не коммитится и брокер отдаёт его снова —
  бесконечный redelivery (DLQ и лимита попыток нет).
- **Нет идемпотентности по `task_id`.** Повторная обработка сообщения перезапишет статус
  задачи результатом последнего выполнения.
- **`api_key` в Kafka-сообщении** передаётся в открытом виде (JSON) — временно, до этапа 5
  (авторизация и защищённое хранение ключей). В логи не попадает.
- **У воркера нет healthcheck** в compose: HTTP-порта нет, а «процесс жив» не говорит
  о здоровье. Диагностика — логи + `restart: unless-stopped`.
- **`docker compose up -d` может вернуть код 1**, если `kafka-init` уже завершился
  (`restart: "no"`, условие `service_completed_successfully`); сервисы при этом стартуют,
  повторный `up -d` возвращает 0.
- **Образы запускаются от root** (`alpine:3.20`, non-root пользователь не создаётся).
- **Легаси `web/` в образе API**: `web/index.html` (этап 1) копируется в `/app/web/` и
  отдаётся `api` по `/*`; React-UI его не использует (в prod статику отдаёт Nginx на :80).
- **Воркер использует только `default_model`** из конфига: выбор модели на запрос
  (поле `params` из контракта) не реализован.
- **Нет ретраев продюсера** сверх одного `WriteMessages` с таймаутом
  `kafka.write_timeout_seconds`: при недоступной Kafka API отвечает `500`.

---

## 10. Что дальше (этап 4+)

Этап 3 завершён: Kafka (продюсер + консюмер), Redis (статусы задач), отдельный процесс
`worker`, graceful shutdown, multi-stage Dockerfile с target'ами `api`/`worker`, compose
с `kafka`/`kafka-init`/`redis`. Дальше:

- **PostgreSQL** — `users`, `dialogs`, `messages` (история диалогов) + механизм миграций.
- **Авторизация** — реальные `/login`, `/register`, `/settings`; хранение API-ключей
  пользователя (после чего `api_key` убирается из Kafka-сообщения).
- **SSE** — транспорт UI↔API вместо поллинга (Redis Pub/Sub как источник событий).
- **Балансировщик** (Nginx/Traefik) перед несколькими инстансами `api`; масштабирование
  `worker` репликами в одной группе `workers` уже поддерживается партиционированием.
- **Надёжность очереди**: DLQ / лимит попыток, `LastOffset` для прода, ретраи продюсера,
  идемпотентность по `task_id`.
- **Техдолг фронтенда**: code-splitting (бандл >500 kB из-за react-markdown), отмена
  поллинга при размонтировании (AbortController/флаг).
- **Безопасность контейнеров**: запуск от non-root пользователя.
