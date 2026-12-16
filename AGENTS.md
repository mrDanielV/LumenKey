# AGENTS.md — LumenKey

## Роль агента
Ты — инженер-исполнитель проекта LumenKey. Работаешь в отдельной сессии по конкретному этапу.
Не расширяй scope. Не рефактори чужое. Не добавляй технологии вне утверждённого стека.

## Стек (зафиксирован)
- Backend: Go (net/http + chi)
- Frontend: React 19 + TypeScript + Vite (НЕ Next.js), Tailwind CSS v4,
  react-router-dom, react-markdown (+ remark-gfm, rehype-highlight)
- Брокер: Kafka (приём запросов)
- Кэш/стриминг: Redis (Pub/Sub + кэш сессий/данных)
- БД: PostgreSQL
- Транспорт UI↔API: SSE (НЕ WebSocket); на этапе 2 UI↔API — поллинг
- AI: DeepSeek API (ключ пользователя)
- Сборка: Docker, целевая ОС — Ubuntu (хост — Windows, VS Code)
- Развёртывание: docker compose

## Версии
- go version go1.26.0
- Docker-образ сборки: `golang:1.26-alpine` (builder), финальный образ: `alpine:3.20`
- Frontend: React 19, TypeScript ~5.x/7.x (по lockfile), Vite 8, Tailwind CSS v4,
  Node 20 (`node:20-alpine`), `nginx:alpine` (prod), Vitest 5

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

## Текущий этап: 2 (React UI + Docker) — ЗАВЕРШЁН
Отдельный React-фронтенд вместо статического `web/index.html`; чат-интерфейс с Markdown-рендерингом
ответов; dev- и prod-режимы в Docker; тесты фронтенда на Vitest. Бэкенд-контракты API не менялись.

### Реализовано
- **Фронтенд** (`frontend/`): React 19 + TypeScript + Vite 8, Tailwind CSS v4 (`@tailwindcss/vite`),
  react-router-dom, react-markdown + remark-gfm + rehype-highlight (CSS-тема `highlight.js/styles/github.css`),
  `@tailwindcss/typography` (`prose`).
- **Роутинг** (`src/main.tsx`): `BrowserRouter` + `Routes`; `/` → редирект на `/chat`;
  маршруты `/chat`, `/login`, `/register`, `/settings` (последние три — заглушки).
- **Страницы** (`src/pages/`): `ChatPage` (компоновка), `LoginPage`, `RegisterPage`, `SettingsPage`.
- **Компоненты чата** (`src/components/chat/`): `Sidebar`, `Header`, `ChatFeed`, `InputForm`
  (textarea с автоувеличением до 150px, Enter — отправка, Shift+Enter — перенос), `ApiKeyInput`
  (password-поле с «глазком»).
- **Хук `useChat`** (`src/hooks/useChat.ts`): состояния `messages`, `isLoading`, `apiKey`,
  `setApiKey`, `sendPrompt`. `Message { id, role: 'user'|'assistant'|'system', content }`.
  Пустой ключ → системное сообщение; ошибка/таймаут → системное сообщение.
- **API-клиент** (`src/api/chatApi.ts`): `fetchGenerate(prompt, apiKey)` → `POST /api/generate` → `task_id`;
  `pollStatus(taskId, onUpdate?)` → `GET /api/status/{task_id}` каждые 1500 мс, лимит **40 попыток (≈60 с)**,
  по превышении — `Error('Polling timeout: task did not complete in time')`. `API_URL` берётся из
  `VITE_API_URL`: `undefined` → `http://localhost:8080` (dev), `""` → same-origin `/api/...` (prod за Nginx).
- **Markdown-рендеринг** ответов ассистента в `ChatFeed` (`<Markdown remarkGfm rehypeHighlight>`).
- **CORS на бэкенде**: `github.com/go-chi/cors`, `AllowedOrigins` из `config.json`
  (`server.cors_allowed_origins`, напр. `["http://localhost:5173"]`), методы `GET/POST/OPTIONS`.
- **Docker**: dev — `frontend/Dockerfile` (`node:20-alpine`, `npm ci`, Vite на 5173, HMR);
  prod — `frontend/Dockerfile.prod` (multi-stage: `node:20-alpine` → `nginx:alpine`) + `frontend/nginx.conf`
  (порт 80, `try_files` для SPA, проксирование `/api/` → `http://api:8080`).
  `docker-compose.yaml`: сервисы `api` (8080), `frontend` (dev, 5173), `frontend-prod` (80).
- **Тесты**: Vitest (`@testing-library/react`, `@testing-library/jest-dom`, jsdom), 11 тестов
  (`chatApi.test.ts` — 7, `useChat.test.ts` — 4), все проходят. Скрипты `npm run test` / `test:run`.

### Не реализовано / ограничения (этап 3+)
- **Code-splitting** не сделан — бандл >500 kB (из-за react-markdown и зависимостей).
- **Отмена поллинга при размонтировании** (AbortController/флаг) не реализована.
- Kafka, Redis, PostgreSQL, SSE-транспорт, балансировщик (Nginx/Traefik) перед инстансами API.
- Историю диалогов (`users`/`dialogs`/`messages`) и авторизацию (реальные `/login`, `/register`, `/settings`) — позже.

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
- Конфигурация `config.json` — раздел `server` содержит `cors_allowed_origins`.
  С этапа 2 middleware CORS реализован (`github.com/go-chi/cors`) и использует этот список
  (для dev-фронта `["http://localhost:5173"]`). В prod за одним origin (Nginx) CORS не требуется.
- Kafka topic: `requests` — сообщение {task_id, client_id, prompt, params}.
- Redis:
  - `status:{task_id}` — статус задачи (pending/done/error + data), TTL.
  - `session:{session_id}` — сессия пользователя (TTL).
- PG: таблицы users, dialogs, messages (миграции — отдельным механизмом).

### Контракты фронтенда (этап 2)
- **API-клиент** `frontend/src/api/chatApi.ts`:
  - `fetchGenerate(prompt: string, apiKey: string): Promise<string>` — POST `/api/generate`,
    тело `{prompt, api_key}`, возвращает `task_id`; на не-2xx бросает `Error` с текстом `error`.
  - `pollStatus(taskId: string, onUpdate?: (status: string) => void): Promise<StatusResponse>` —
    GET `/api/status/{task_id}` с интервалом 1500 мс, лимит 40 попыток (~60 с);
    резолвится при `done`/`error`, при превышении лимита — `Error('Polling timeout: ...')`.
  - `API_URL`: `VITE_API_URL === undefined` → `http://localhost:8080` (dev);
    `VITE_API_URL === ""` → относительные `/api/...` (prod за Nginx); иначе — как задано.
- **Хук** `frontend/src/hooks/useChat.ts`:
  - `Message { id: string; role: 'user' | 'assistant' | 'system'; content: string }`.
  - Возвращает `{ messages, isLoading, apiKey, setApiKey, sendPrompt }`.
  - `sendPrompt(prompt)`: пустой ключ → системное сообщение «Введите API-ключ»; иначе
    user-сообщение → `fetchGenerate` → `pollStatus` → assistant (data) или system (ошибка/таймаут).
- **Роутинг** (`frontend/src/main.tsx`, react-router-dom): `/` → `/chat`; `/chat`, `/login`,
  `/register`, `/settings` (три последних — заглушки этапа 2).

## Формат ответа агента
- Что сделано (файлы/изменения).
- Как проверить (команды).
- Вопросы/риски (если есть).