# ARCHITECTURE.md — LumenKey

Документ описывает текущую реализацию проекта **LumenKey: этап 1 (Сквозной срез) + этап 2 (React UI + Docker)**.
Бэкенд-часть (разделы 2–6, 8) — из этапа 1; фронтенд добавлен на этапе 2 (разделы 3.1, 4.1, 7).
Более поздние этапы (Kafka, Redis, PostgreSQL, SSE, балансировщик) здесь намеренно не детализируются —
см. раздел «Что дальше».

---

## 1. Обзор

**LumenKey** — учебный проект: UI для общения с AI. В перспективе — распределённая архитектура
(Kafka + Redis + PostgreSQL + отдельный React-фронт), но она вводится постепенно, по этапам.

**Текущий этап — 1 (Сквозной срез).** Это Go-монолит, который:

1. принимает от пользователя API-ключ и промпт через веб-страницу;
2. асинхронно отправляет промпт в **DeepSeek API**;
3. возвращает результат обратно в UI через **поллинг** статуса задачи.

Всё упаковано в Docker (`docker compose up`).

**Ключевая идея этапа 1** — получить работающий «сквозной срез» системы:
от UI до внешнего AI-сервиса и обратно, с минимальным, но честным набором компонентов
(конфиг, хранилище статусов, воркер, producer-задел на будущую очередь, HTTP-слой, статика).
Каждая «заглушка» (in-memory store вместо Redis, горутина вместо Kafka) спроектирована так,
чтобы заменяться на реальную инфраструктуру без изменения публичных контрактов.

---

## 2. Схема модулей

```mermaid
flowchart TD
    main["cmd/api/main.go"]
    config["internal/config"]
    store["internal/store"]
    worker["internal/worker"]
    producer["internal/producer"]
    server["internal/server"]
    web["web/index.html"]
    deepseek["DeepSeek API"]

    main -->|"config.Load"| config
    main -->|"store.NewMemoryStore"| store
    main -->|"worker.NewWorker"| worker
    main -->|"producer.NewProducer"| producer
    main -->|"server.NewRouter"| server

    producer -->|"go worker.Process"| worker
    server -->|"POST /api/generate to producer.Submit"| producer
    server -->|"GET /api/status/task_id to store.GetStatus"| store
    server -->|"static files from static_dir"| web

    worker -->|"HTTP POST with context timeout"| deepseek
    worker -->|"store.SetStatus done/error"| store
```

Текстом (для просмотра без рендера Mermaid):

```
cmd/api/main.go
  ├─ config.Load("config.json")            → *config.Config
  ├─ store.NewMemoryStore()                → store.TaskStore
  ├─ worker.NewWorker(st, timeout)         → *worker.Worker
  ├─ producer.NewProducer(w)               → *producer.Producer
  └─ server.NewRouter(st, prod, cfg)       → http.Handler
        │
        ├─ POST /api/generate  → handleGenerate → producer.Submit(...) → 202 {task_id}
        ├─ GET  /api/status/{task_id} → handleStatus → store.GetStatus(...) → 200/404
        └─ /*                  → http.FileServer(cfg.GetServer().StaticDir)
                                    (по "/" отдаётся web/index.html)

producer.Submit → go worker.Process(taskID, prompt, apiKey, model, baseURL)
worker.Process → context.WithTimeout → POST к DeepSeek → choices[0].message.content
               → store.SetStatus(taskID, "done"|"error", ...)
```

### Назначение пакетов

| Пакет | Файл | Ответственность |
|-------|------|-----------------|
| `config` | `internal/config/config.go` | Загрузка/доступ к `config.json`. `Load`, `GetServer`, `GetModel`, `GetDefaultModel`. |
| `store` | `internal/store/store.go` | Интерфейс `TaskStore` и реализация `memoryStore` (`sync.RWMutex` + `map`). Заглушка Redis. |
| `worker` | `internal/worker/worker.go` | `Worker.Process`: вызов DeepSeek API, парсинг ответа, запись статуса. |
| `producer` | `internal/producer/producer.go` | `Producer.Submit`: запуск `go worker.Process(...)`. Задел на Kafka. |
| `server` | `internal/server/server.go` | Роутер chi, хендлеры API, раздача статики. |

---

## 3. Поток данных (пошагово)

1. **UI → API.** Пользователь вводит API-ключ и промпт на `web/index.html`; браузер шлёт
   `POST /api/generate` с телом `{"prompt": "...", "api_key": "sk-..."}`.

2. **Сервер (handleGenerate).**
   - Парсит JSON, валидирует: пустые `api_key`/`prompt` → `400`.
   - Берёт модель по умолчанию: `cfg.GetDefaultModel()`.
   - Генерирует `taskID := uuid.New().String()`.
   - `store.SetStatus(taskID, "pending", "", "")`.
   - `producer.Submit(taskID, prompt, apiKey, modelCfg)`.
   - Отвечает `202 Accepted` с `{"task_id": "..."}`.

3. **Producer.** `Submit` выполняет `go worker.Process(taskID, prompt, apiKey, model, baseURL)` —
   обработка уходит в отдельную горутину, HTTP-запрос к API не блокируется на время работы DeepSeek.

4. **Worker (Process).**
   - `ctx, cancel := context.WithTimeout(context.Background(), w.timeout)` (+ `defer cancel()`),
     где `w.timeout = ai.timeout_seconds`.
   - Формирует JSON `{model, messages:[{role:"user", content:prompt}]}`.
   - `http.NewRequestWithContext(ctx, "POST", baseURL, body)`; заголовки
     `Content-Type: application/json`, `Authorization: Bearer <apiKey>`.
   - `httpClient.Do(req)`.
     - ошибка сети/таймаута → `SetStatus(taskID, "error", "", err.Error())`.
     - статус ответа ≠ 200 → `SetStatus(..., "error", "", "DeepSeek API error: <code>")`.
   - Парсит `choices[0].message.content`.
     - успех → `SetStatus(taskID, "done", content, "")`.
     - ошибка парсинга / пустые `choices` → `SetStatus(..., "error", "", "failed to parse DeepSeek response")`.
   - API-ключ и промпты **не логируются**.

5. **UI поллинг.** Браузер каждые **1.5 сек** шлёт `GET /api/status/{task_id}` и по ответу:
   - `pending` — продолжает ждать (крутится спиннер);
   - `done` — выводит `data` как ответ AI;
   - `error` — выводит сообщение об ошибке (`data.error`);
   - `404` — задача не найдена.

---

## 3.1. Фронтенд (этап 2)

Чат-интерфейс на **React 19 + TypeScript + Vite 8 + Tailwind CSS v4** (`frontend/`).
Отдельное приложение; с бэкендом общается по HTTP (`/api/generate`, `/api/status/{task_id}`).

### Поток данных (фронт)

```mermaid
flowchart TD
    InputForm["InputForm (textarea + ApiKeyInput)"]
    useChat["useChat (messages, isLoading, apiKey, sendPrompt)"]
    chatApi["chatApi (fetchGenerate, pollStatus)"]
    goApi["Go API (api:8080 /api/*)"]
    deepseek["DeepSeek API"]
    ChatFeed["ChatFeed (сообщения + Markdown)"]

    InputForm -->|"sendPrompt(prompt)"| useChat
    useChat -->|"fetchGenerate → task_id"| chatApi
    useChat -->|"pollStatus(taskId)"| chatApi
    chatApi -->|"POST /api/generate, GET /api/status/{task_id}"| goApi
    goApi -->|"async"| deepseek
    goApi -->|"status done → data / error"| chatApi
    chatApi -->|"StatusResponse"| useChat
    useChat -->|"messages, isLoading"| ChatFeed
```

Текстом:

```
InputForm ──sendPrompt──▶ useChat ──fetchGenerate──▶ chatApi ──POST /api/generate──▶ Go API ──▶ DeepSeek
                            │                        │
                            │                        └─pollStatus (1500 мс, ≤40 попыток)─▶ GET /api/status/{task_id} ─▶ Go API
                            │◀──────────── StatusResponse (status, data?, error?) ───────────┘
                            └─ messages, isLoading ─▶ ChatFeed (рендер Markdown ответа ассистента)
```

### Структура папок фронтенда

```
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
    │   └── useChat.test.ts        # 3 теста (пустой ключ, успех, ошибка сети) + таймаут поллинга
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

На этапе 2 в `internal/server` добавлено middleware `github.com/go-chi/cors`:
`AllowedOrigins` берётся из `config.json` (`server.cors_allowed_origins`, для dev —
`["http://localhost:5173"]`), методы `GET/POST/OPTIONS`, заголовки `Accept/Content-Type`.
В production фронт и API под одним origin (Nginx), поэтому CORS не требуется, но middleware остаётся.

---

## 4. Структура папок

```
LumenKey/
├── cmd/
│   └── api/
│       └── main.go            # Точка входа: сборка зависимостей и запуск сервера
├── internal/
│   ├── config/
│   │   ├── config.go          # Config, ServerConfig, AIConfig, ModelConfig; Load + геттеры
│   │   └── config_test.go     # Тесты пакета config (80%)
│   ├── producer/
│   │   └── producer.go        # Producer.Submit → go worker.Process (задел на Kafka)
│   ├── server/
│   │   ├── server.go          # NewRouter (chi), handleGenerate, handleStatus, writeJSON
│   │   └── server_test.go     # Тесты хендлеров через httptest (92.3%)
│   ├── store/
│   │   ├── store.go           # TaskStore + memoryStore (sync.RWMutex + map)
│   │   └── store_test.go      # Тесты store (100%)
│   └── worker/
│       └── worker.go          # Worker.Process: вызов DeepSeek API (context.WithTimeout)
├── frontend/                  # React-фронтенд (этап 2): см. раздел 3.1
│   ├── Dockerfile             # dev-образ (Vite на 5173)
│   ├── Dockerfile.prod        # prod-образ (Nginx на 80)
│   └── nginx.conf             # SPA try_files + проксирование /api/ → api:8080
├── web/
│   └── index.html             # (этап 1) статическая заглушка UI на Vanilla JS
├── config.json                # Конфигурация приложения (порт, static_dir, модели, таймаут, cors_allowed_origins)
├── Dockerfile                 # Multi-stage сборка API: golang:1.26-alpine → alpine:3.20
├── docker-compose.yaml        # Сервисы api (8080), frontend (dev, 5173), frontend-prod (80)
├── .dockerignore              # Исключения контекста сборки
├── .gitignore                 # Исключения git (секреты, артефакты)
├── go.mod / go.sum            # Модуль lumenkey и зависимости
├── AGENTS.md                  # Правила работы агента, стек, контракты, статус этапов
├── ARCHITECTURE.md            # Этот документ
└── README.md                  # Краткое описание проекта
```

---

## 5. Контракты API

### POST /api/generate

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
  - `400 Bad Request` — `{"error":"invalid json"}` / `{"error":"api_key is required"}` / `{"error":"prompt is required"}`.
  - `500 Internal Server Error` — `{"error":"default model is not configured"}` (конфиг без `default_model`).

### GET /api/status/{task_id}

Получить статус задачи.

- **Успех:** `200 OK`
  ```json
  { "status": "pending" }
  { "status": "done",  "data": "текст ответа" }
  { "status": "error", "error": "DeepSeek API error: 401" }
  ```
  (поле `data` — только при `done`; поле `error` — только при `error`; оба `omitempty`).
- **Не найдено:** `404 Not Found`
  ```json
  { "error": "task not found" }
  ```

### Формат `statusResponse` (сервер)

```go
type statusResponse struct {
    Status string  `json:"status"`
    Data   *string `json:"data,omitempty"`
    Error  string  `json:"error,omitempty"`
}
```

---

## 6. Конфигурация (config.json)

Файл в корне проекта, читается `config.Load("config.json")` при старте.
При ошибке загрузки процесс завершается (`log.Fatalf`).

| Поле | Тип | Назначение |
|------|-----|-----------|
| `server.port` | string | Порт HTTP-сервера (`ListenAndServe(":"+port)`). Этап 1: `"8080"`. |
| `server.static_dir` | string | Каталог статики для `http.FileServer` (`/` → `index.html`). Этап 1: `"web"`. |
| `server.cors_allowed_origins` | []string | **Задел этапа 2**: список origins для CORS, когда фронт станет отдельным приложением. На этапе 1 middleware CORS не реализован. |
| `ai.timeout_seconds` | int | Таймаут запроса к DeepSeek (`time.Duration(...) * time.Second` → `context.WithTimeout`). Этап 1: `30`. |
| `models[]` | array | Список моделей. |
| `models[].model` | string | Имя модели для поля `model` в запросе к API (`deepseek-chat`, `deepseek-coder`). |
| `models[].base_url` | string | Endpoint DeepSeek API (`https://api.deepseek.com/chat/completions`). |
| `default_model` | string | Имя модели по умолчанию; используется хендлером `generate` через `GetDefaultModel()`. |

Пример структуры:

```json
{
  "server": { "port": "8080", "static_dir": "web", "cors_allowed_origins": [] },
  "ai": { "timeout_seconds": 30 },
  "models": [
    { "model": "deepseek-chat",  "base_url": "https://api.deepseek.com/chat/completions" },
    { "model": "deepseek-coder", "base_url": "https://api.deepseek.com/chat/completions" }
  ],
  "default_model": "deepseek-chat"
}
```

> Примечание: секретов в `config.json` нет — API-ключ пользователь присылает в теле запроса
> и он живёт только в памяти воркера (не логируется, не пишется на диск).

---

## 7. Docker

### Dockerfile (multi-stage)

1. **builder** — `golang:1.26-alpine`:
   - копирует `go.mod`/`go.sum`, `go mod download` (кешируемый слой);
   - копирует исходники, собирает статический бинарь:
     `CGO_ENABLED=0 GOOS=linux go build -o /build/lumenkey ./cmd/api`.
2. **final** — `alpine:3.20`:
   - копирует бинарь `/app/lumenkey`;
   - копирует `web/` → `/app/web/` и `config.json` → `/app/config.json`;
   - `EXPOSE 8080`, `CMD ["/app/lumenkey"]`.

### docker-compose.yaml

- сервис **`api`**: сборка из `.`, `container_name: lumenkey-api`, порт `8080:8080`,
  `env_file: .env`, `restart: unless-stopped`.
- сервис **`frontend`** (dev): `build: ./frontend`, порт `5173:5173`, volume `./frontend:/app`
  (+ анонимный `/app/node_modules`) для HMR, `restart: unless-stopped`.
- сервис **`frontend-prod`**: `build: {context: ./frontend, dockerfile: Dockerfile.prod}`,
  порт `80:80`, `depends_on: api`, `restart: unless-stopped`.

### Фронтенд: dev-режим (Vite)

`frontend/Dockerfile` (multi-stage не нужен):
1. `node:20-alpine`, `WORKDIR /app`, `COPY package*.json`, `npm ci`.
2. `COPY . .`, `EXPOSE 5173`, `CMD ["npm","run","dev","--","--host","0.0.0.0"]`.
3. `vite.config.ts`: `server { host: '0.0.0.0', port: 5173, watch: { usePolling: true } }`
   (polling — для hot-reload на Windows-хосте).
4. Фронт доступен на `http://localhost:5173/chat`, ходит на бэкенд по `http://localhost:8080`
   (CORS разрешён для `http://localhost:5173`).

### Фронтенд: prod-режим (Nginx)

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

Итог: в prod фронт доступен на `http://localhost/chat`, запросы `/api/*` идут через Nginx → `api:8080`
(один origin, CORS не задействован).

### Сборка и запуск

```bash
# собрать и запустить все сервисы (api + frontend dev + frontend-prod)
docker compose up --build

# в фоне
docker compose up --build -d

# остановить
docker compose down
```

После старта:
- prod UI (Nginx): `http://localhost/chat`
- dev UI (Vite): `http://localhost:5173/chat`
- API напрямую: `http://localhost:8080`

---

## 8. Тесты

Покрытие по пакетам (этап 1):

| Пакет | Покрытие | Что проверяется |
|-------|----------|-----------------|
| `internal/store` | **100%** | Set/Get, перезапись, error-статус, конкурентный доступ. |
| `internal/config` | **80%** | `Load` (валид/битый JSON), `GetModel` (найдено/нет), `GetDefaultModel`. |
| `internal/server` | **92.3%** | `generate` (валид/без ключа/без промпта/битый JSON), `status` (404/200) через `httptest`. |
| `worker`, `producer` | не тестируются | Требуют мок-сервер DeepSeek — вне scope этапа 1. |

Запуск:

```bash
go test ./...            # все тесты
go test -cover ./...     # с процентом покрытия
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

## 9. Что дальше (этап 3+)

Этап 2 завершён (React UI + Docker dev/prod, CORS, поллинг с лимитом, Markdown-рендеринг, тесты).
Дальше:

- **Kafka** — приём запросов (Producer сейчас — задел: `Submit` заменится публикацией в topic `requests`).
- **Redis** — статусы задач (`status:{task_id}`, TTL вместо in-memory `store`), сессии, стриминг.
- **PostgreSQL** — `users`, `dialogs`, `messages` (история диалогов) + авторизация
  (реальные `/login`, `/register`, `/settings` вместо заглушек).
- **SSE** — транспорт UI↔API вместо поллинга (сейчас — поллинг каждые 1500 мс).
- **Балансировщик** (Nginx/Traefik) перед несколькими инстансами API.
- **Техдолг фронтенда**: code-splitting (бандл >500 kB из-за react-markdown), отмена поллинга
  при размонтировании компонента (AbortController/флаг).
- **Тесты** на `worker` и `producer` (требуют мок-сервера DeepSeek).
