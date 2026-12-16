# LumenKey

Учебный проект: UI для AI с распределённой архитектурой в перспективе.

Текущий этап — **2 (React UI + Docker)**: отдельный React-фронтенд вместо статической страницы,
чат с Markdown-рендерингом ответов, dev- и prod-режимы в Docker (Vite / Nginx), тесты на Vitest.
Бэкенд (этап 1) — Go-монолит, который принимает промпт, асинхронно обрабатывает его через
DeepSeek API и возвращает результат в UI через поллинг.

## Быстрый старт

```bash
# 1. Собрать и запустить (api + frontend dev + frontend-prod)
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

- **Go 1.26** — HTTP-сервер (`net/http` + `chi`), CORS (`go-chi/cors`).
- **React 19 + TypeScript + Vite** — интерфейс (`frontend/`): Tailwind CSS v4, react-router-dom,
  react-markdown + remark-gfm + rehype-highlight.
- **DeepSeek API** — вызов LLM (OpenAI-совместимый формат).
- **Docker** — multi-stage сборка бэкенда (`golang:1.26-alpine` → `alpine:3.20`), фронт в dev
  (`node:20-alpine`, Vite) и prod (`node:20-alpine` → `nginx:alpine`).

Подробнее — в [ARCHITECTURE.md](ARCHITECTURE.md).

## Структура проекта

```text
lumenkey/
├── cmd/api/              # точка входа (main.go)
├── internal/
│   ├── config/           # загрузка config.json + геттеры
│   ├── server/           # роутер chi и хендлеры API (+ CORS)
│   ├── producer/         # постановка задачи (задел на Kafka)
│   ├── worker/           # вызов DeepSeek API
│   └── store/            # in-memory хранилище статусов (заглушка Redis)
├── frontend/             # React 19 + TS + Vite
│   ├── src/
│   │   ├── pages/        # ChatPage, Login/Register/Settings (заглушки)
│   │   ├── components/chat/  # Sidebar, Header, ChatFeed, InputForm, ApiKeyInput
│   │   ├── hooks/        # useChat
│   │   └── api/          # chatApi (fetchGenerate, pollStatus)
│   ├── Dockerfile        # dev (Vite, 5173)
│   ├── Dockerfile.prod   # prod (Nginx, 80)
│   └── nginx.conf        # SPA + проксирование /api/ → api:8080
├── web/                  # (этап 1) статика index.html
├── config.json           # конфигурация (порт, модели, таймаут, cors_allowed_origins)
├── Dockerfile            # multi-stage сборка API
└── docker-compose.yaml   # сервисы api (8080), frontend (5173), frontend-prod (80)
```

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

Полные контракты и коды ошибок — в [ARCHITECTURE.md](ARCHITECTURE.md).

CORS (middleware `go-chi/cors`) разрешает origins из `config.json` → `server.cors_allowed_origins`
(для dev-фронта — `["http://localhost:5173"]`). В prod фронт и API под одним origin (Nginx), CORS не нужен.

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

**Бэкенд (Go):**

| Пакет | Покрытие |
|-------|----------|
| `internal/store` | 100% |
| `internal/server` | 92.3% |
| `internal/config` | 80% |

Тесты на `worker` и `producer` — вне scope этапа 1 (требуют мок-сервера для DeepSeek).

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

- **Этап 1 (Сквозной срез)** — завершён: Go-монолит, поллинг, in-memory store.
- **Этап 2 (React UI + Docker)** — завершён: React-фронтенд, Markdown-рендеринг, CORS,
  dev/prod Docker (Vite/Nginx), тесты Vitest (11).
- **Этап 3+** — в планах: Kafka, Redis, PostgreSQL, SSE, балансировщик; code-splitting и
  отмена поллинга при размонтировании.

## Документация

- [ARCHITECTURE.md](ARCHITECTURE.md) — архитектура, схема модулей, поток данных, контракты.
- [AGENTS.md](AGENTS.md) — инструкция для агента-кодера (правила, контракты, стек).