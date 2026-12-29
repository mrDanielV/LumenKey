# AGENTS.md — LumenKey

## Роль агента
Ты — инженер-исполнитель проекта LumenKey. Работаешь в отдельной сессии по конкретному этапу.
Не расширяй scope. Не рефактори чужое. Не добавляй технологии вне утверждённого стека.

## Стек (зафиксирован)
- Backend: Go (net/http + chi)
- Frontend: React 19 + TypeScript + Vite (НЕ Next.js), Tailwind CSS v4,
  react-router-dom, react-markdown (+ remark-gfm, rehype-highlight); линтер — oxlint
  (`frontend/.oxlintrc.json`, `npm run lint`; ESLint не используется)
- Брокер: Kafka (приём запросов) — клиент `github.com/segmentio/kafka-go`
- Кэш/статусы: Redis — клиент `github.com/redis/go-redis/v9`; в тестах — `github.com/alicebob/miniredis/v2`
- БД: PostgreSQL
- Транспорт UI↔API: SSE (НЕ WebSocket); на этапах 2–3 UI↔API — поллинг
- AI: DeepSeek API (ключ пользователя; вызывается только воркером)
- Сборка: Docker, целевая ОС — Ubuntu (хост — Windows, VS Code)
- Развёртывание: docker compose
- Прочее: `github.com/go-chi/cors`, `github.com/google/uuid`

## Версии
- go version go1.26.0
- Docker-образ сборки: `golang:1.26-alpine` (builder), финальный образ: `alpine:3.20`
- Бэкенд-образы: один `Dockerfile` (multi-stage) с target'ами `worker` и `api`; `api` — последний
  stage (default для `docker build .`)
- Инфраструктура (compose): `apache/kafka:3.9.0` (KRaft), `redis:7-alpine`
- Frontend: React 19, TypeScript 7.x (по lockfile: `~7.0.2`), Vite 8, Tailwind CSS v4,
  Node 20 (`node:20-alpine`), `nginx:alpine` (prod), Vitest 5, линтер — oxlint
- `@types/node` в `frontend/package.json` — `^26.x`, то есть новее рантайма `node:20-alpine`:
  типы могут описывать API, которых на Node 20 нет; при использовании новых API Node
  ориентироваться на `node:20-alpine`, а не на типы

## Этап 1 (Сквозной срез) — ЗАВЕРШЁН (историческая справка)
Go-монолит, который принимает промпт в UI, асинхронно обрабатывает его через внешний AI API
и возвращает результат в UI через поллинг. Всё упаковано в Docker (docker compose).
На этапе 3 заменено: `memoryStore` → `RedisStore`, `producer.Submit` → `KafkaProducer.Publish`
в топик `requests`, обработка вынесена в отдельный процесс `worker`.

### Реализовано
- `cmd/api/main.go` — точка входа: `config.Load("config.json")` → `store.NewMemoryStore()` →
  `worker.NewWorker(st, timeout)` → `producer.NewProducer(w)` → `server.NewRouter(st, prod, cfg)` →
  `http.ListenAndServe(":"+cfg.GetServer().Port, router)`.
- `internal/config` — загрузка `config.json` (`Load`), геттеры `GetServer`, `GetModel`, `GetDefaultModel`.
- `internal/server` — роутер chi, хендлеры `POST /api/generate` и `GET /api/status/{task_id}`,
  раздача статики `/*` из `server.static_dir` через `http.FileServer`.
- `internal/producer` — `Producer.Submit` запускает `go worker.Process(...)` (на этапе 3 заменено
  на `MessageProducer`/`KafkaProducer`: публикация в топик `requests`).
- `internal/worker` — `Worker.Process`: вызов AI API через `http.Client` + `context.WithTimeout`,
  парсинг `choices[0].message.content`, запись статуса `done`/`error`. Ключ API не логируется.
- `internal/store` — `TaskStore` на `sync.RWMutex` + `map` (на этапе 3 основной реализацией стал
  `RedisStore`; `memoryStore` оставлен для тестов).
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

## Этап 2 (React UI + Docker) — ЗАВЕРШЁН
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
- Kafka, Redis — реализованы на этапе 3 (см. ниже).
- PostgreSQL, SSE-транспорт, балансировщик (Nginx/Traefik) перед инстансами API.
- Историю диалогов (`users`/`dialogs`/`messages`) и авторизацию (реальные `/login`, `/register`, `/settings`) — позже.

## Этап 3 (Kafka + Redis) — ЗАВЕРШЁН
Приём задачи и её обработка разнесены по двум процессам: `api` (HTTP) и `worker` (Kafka-консюмер).
Очередь — Kafka (топик `requests`), статусы задач — Redis (`status:{task_id}`).
HTTP-контракт (`/api/generate`, `/api/status/{task_id}`) не изменился; вызовов AI API в `api` нет.

### Реализовано
- **`cmd/api/main.go`**: `config.Load` → `store.NewRedisStore` + `Ping` → `producer.NewKafkaProducer` →
  `server.NewRouter` → `http.Server` (`ReadTimeout` 5s, `WriteTimeout` = `kafka.write_timeout_seconds`+7s,
  не меньше 10s, `IdleTimeout` 60s) → graceful shutdown по SIGINT/SIGTERM
  (`srv.Shutdown` → `pub.Close` → `st.Close`).
- **`cmd/worker/main.go`**: `config.Load` → `GetDefaultModel` → `RedisStore` + `Ping` →
  `worker.NewWorker(st, ai.timeout_seconds, redis.write_timeout_seconds)` →
  `kafka.NewKafkaConsumer(cfg.GetKafka(), w, model, baseURL)` → `cons.Run(ctx)`; без HTTP-порта.
- **`internal/config`**: секции `kafka` (`bootstrap_servers`, `topic`, `partitions`,
  `replication_factor`, `group_id`, `write_timeout_seconds`) и `redis` (`addr`, `ttl_seconds`,
  `timeout_seconds`, `write_timeout_seconds`); валидация этих секций в `Config.validate`;
  `GetKafka`, `GetRedis`, `RedisConfig.TTL/Timeout/WriteTimeout`, `KafkaConfig.WriteTimeout`.
- **`internal/store`**: `TaskStore` (`Set`, `Get`, `Close`) + `Task`; `RedisStore` (`NewRedisStore`,
  `NewRedisStoreWithClient`, ключ `status:{task_id}`, JSON `{status, data?, error?}`, TTL, `Ping`,
  идемпотентный `Close`); `memoryStore` оставлен для тестов.
- **`internal/producer`**: `Message {task_id, prompt, api_key}` + интерфейс `MessageProducer`
  (`Publish`, `Close`); `KafkaProducer` (kafka-go): `Balancer: Hash` (ключ = `task_id`),
  `RequiredAcks: RequireAll`, `Async: false`, `WriteTimeout`, `AllowAutoTopicCreation: false`.
- **`internal/kafka`**: `Consumer` — чтение `requests` в группе `workers`, `StartOffset: FirstOffset`,
  `CommitInterval: 0` (ручной коммит), at-least-once (коммит только после успешной обработки),
  битый JSON логируется и коммитится, retry при ошибке `FetchMessage`, graceful shutdown по `ctx`,
  идемпотентный `Close`.
- **`internal/worker`**: `Process(...) error` — возвращает ошибку только при сбое записи статуса
  (чтобы консюмер не коммитил сообщение); запись статуса идёт с `context.WithoutCancel` +
  `redis.write_timeout_seconds`; ошибки AI API — штатный статус `error`.
- **`internal/server`**: `handleGenerate` пишет `pending`, затем синхронно публикует в Kafka
  (`context.WithoutCancel` + `kafka.write_timeout_seconds`); новые `500`:
  `failed to save task status`, `failed to publish task`, `failed to load task status`.
- **Docker**: `Dockerfile` multi-stage (`golang:1.26-alpine` → `alpine:3.20`), target'ы `worker`
  и `api` (`api` — последний stage = default для `docker build .`), exec-форма `CMD`;
  `docker-compose.yaml`: `api`, `worker`, `kafka` (`apache/kafka:3.9.0`), `kafka-init`
  (создаёт топик `requests`: 3 партиции, RF=1, и задаёт retention: 1 час / 1 ГБ на партицию),
  `redis` (`redis:7-alpine`), а также
  `frontend`/`frontend-prod`; `depends_on` с `healthcheck` / `service_completed_successfully`.
- **Тесты**: `config` 96.1%, `store` 100%, `server` 100%, `worker` 94.6%, `kafka` 92.3%,
  `producer` 86.7% (miniredis, моки Kafka writer/reader и AI API).

### Ограничения этапа 3
- `FirstOffset` при отсутствии сохранённого оффсета у группы `workers` (грязный топик → повторная
  обработка старых сообщений); в проде — `LastOffset`.
- «Отравленная» задача при недоступном Redis: сообщение не коммитится → бесконечный redelivery, DLQ нет.
- `api_key` едет в Kafka-сообщении в открытом виде — временно, до этапа 5.
- `docker compose up -d` может вернуть код 1, если `kafka-init` уже завершён (`restart: "no"`).
- Образы запускаются от root; у `worker` нет healthcheck.
- Легаси `web/` остаётся в образе `api` (React-UI его не использует, в prod перекрыт Nginx).
- Нет идемпотентности по `task_id`, ретраев продюсера и выбора модели на запрос (`params`).

### Не реализовано (этап 4+)
- PostgreSQL (`users`, `dialogs`, `messages`) и авторизация (реальные `/login`, `/register`, `/settings`).
- SSE-транспорт (сейчас поллинг), балансировщик (Nginx/Traefik) перед инстансами API.
- DLQ/ретраи очереди, `LastOffset` для прода, non-root в образах.
- Фронтенд-техдолг: code-splitting, отмена поллинга при размонтировании.

## Текущий этап: 4 (Аутентификация + data-service) — В РАБОТЕ
Аутентификация пользователей (регистрация / вход / выход, сессии в Redis, cookie `session_id`)
и выделенный сервис данных `data-service` (PostgreSQL, gRPC-сервер). HTTP-контракты
`/api/generate` и `/api/status/{task_id}` и Kafka-контракт не меняются.

### Зафиксированные решения этапа 4
- **Транспорт `api` ↔ `data-service`:** gRPC, **без TLS** (внутренняя docker-сеть).
- **Пароли:** bcrypt, cost 12. Пароль и его хэш **никогда не логируются**.
- **Сессии:** Redis, ключ `session:{token}` → `user_id`, TTL из `config.json` (7 дней).
  Создаёт/удаляет сессию data-service (`Login`/`Logout`), `api` только читает (middleware).
  Константы ключей — общий пакет `internal/rediskeys` (доступен обоим бинарям; создан авансом на
  шаге 3, подключается на шагах 5/8, не удалять/не переделывать — см. «Сделано (шаг 3)»).
- **Кука:** `session_id`, `HttpOnly`, `SameSite=Lax`, `Path=/`; `Secure=false` в dev
  (Vite 5173), `Secure=true` в prod (Nginx) — по конфигу.
- **`email_verified`:** поле `bool DEFAULT false` в БД. Верификация email — позже
  (мини-этап 5x / этап 5): `Register` письмо не шлёт, флаг нигде не проверяется,
  вход разрешён с `false`. Секция `smtp` в `config.json` — опциональная, пустая;
  код отправки писем на этапе 4 не пишется.
- **Таблица диалогов — `dialogs`** (не `topics`).
- **ORM нет:** нативный SQL + `pgxpool`.
- **Миграции:** golang-migrate, SQL в `migrations/`, запуск при старте data-service.
- **gRPC-интерсепторы:** лог, таймаут, recover.
- **API-ключ пользователя** (`models.key`) — AES-GCM с ключом из env, в открытом виде не
  хранить. Поле заложить, реализация — этап 5.
- **Kafka-контракт не меняется** (переход на `user_id` — этап 5). `worker`, Kafka-консьюмер
  и вызовы AI API на этапе 4 не трогаются.
- **Справочник моделей — в `config.json`** (seed моделей в БД не делаем); таблица `models` в БД —
  пользовательские связки «пользователь + модель» (`user_id`, `model_code`,
  `UNIQUE (user_id, model_code)`), `models.id` — UUID.
- **Стили:** `styles.id` — текстовый PK (`neutral` / `formal` / `friendly`), `dialogs.model_code` — строка.
- **`server.cookie_secure`** в `config.json`: `false` в dev, `true` в prod.
- **Секция `smtp` опциональна** (`"smtp": {}` — задел, код отправки писем не пишется).
- **Секция `postgres` в `config.json` опциональна для `config.Load`** — `api`/`worker` PostgreSQL
  не используют и без неё работают; частично заданная секция → ошибка валидации.
- **`internal/users` (шаг 4):** `name` опционален (пустая строка допустима — фича, не обязаловка);
  pre-check дубля email не делаем — источник истины unique-ограничение БД (`23505` → `ErrEmailTaken`);
  `23503` → `ErrInvalidStyle`; `UpdateSettings` — **без транзакции** (ограничение);
  `ModelRepository` в `UserService` не передаётся до этапа 5 (меньше зависимостей);
  маппинг `pgconn.PgError` — в `internal/users`; тесты — ручные fake-структуры репозиториев.

### Сделано (шаг 1)
- `proto/data.proto` — контракт `lumenkey.data.v1.DataService` (только методы этапа 4).
- `internal/pb/data.pb.go`, `internal/pb/data_grpc.pb.go` — сгенерированный Go-код.
- `Makefile` — цель `proto` (генерация: `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc`).

### Сделано (шаг 2)
- `docker-compose.yaml` — сервис `postgres` (`postgres:16-alpine`, `env_file: .env`, порт `5432`,
  том `pgdata`, healthcheck `pg_isready`, `restart: unless-stopped`), том `pgdata` в `volumes`.
- `.env.example` — шаблон `POSTGRES_USER`/`POSTGRES_PASSWORD`/`POSTGRES_DB` (`.env` в `.gitignore`).
- `migrations/`: `0001_init.{up,down}.sql` (расширение `citext` + 6 таблиц) и
  `0002_seed.{up,down}.sql` (сид `styles`, идемпотентный).
- `config.json`: секции `postgres` (`host`/`port`/`db`/`sslmode`), `smtp: {}`, `server.cookie_secure: false`.
- `internal/config`: `PostgresConfig` (+ `IsSet`, `GetPostgres`, опциональная валидация),
  `ServerConfig.CookieSecure`; тесты на опциональность секции, валидацию и `cookie_secure`.

### Сделано (шаг 3)
- `internal/db` — слой доступа к данным `data-service` на нативном SQL (ORM нет):
  - `pool.go`: `NewPool(ctx, cfg config.PostgresConfig)` — DSN из секции `postgres`
    (`host`/`port`/`db`/`sslmode`) + env `POSTGRES_USER`/`POSTGRES_PASSWORD` (пустые → ошибка,
    пароль не логируется и не попадает в текст ошибок), `pgxpool.New` → `Ping` с таймаутом 3 с
    (при ошибке пул закрывается). Интерфейс `Querier` (`Query`/`QueryRow`/`Exec`) — общий для
    репозиториев, его реализуют `*pgxpool.Pool` (прод) и `pgxmock.PgxPoolIface` (тесты).
  - `errors.go`: `ErrNotFound` (сентинел, сравнивать через `errors.Is`), `wrapNotFound`
    (`pgx.ErrNoRows` → `ErrNotFound`, прочие ошибки — как есть).
  - `user_repo.go`: `User` + `UserRepository` / `NewUserRepository` — `Create` (возвращает `id`),
    `GetByEmail`, `GetByID`, `Update` (`name`/`about`, 0 строк → `ErrNotFound`).
  - `style_repo.go`: `Style` + `StyleRepository` / `NewStyleRepository` — `GetByID`, `List`.
  - `model_repo.go`: `UserModel` (`Key *string`, `StyleID *string`) + `ModelRepository` /
    `NewModelRepository` — `GetByUserAndCode`, `Upsert` (`ON CONFLICT (user_id, model_code)`), `ListByUser`.
  - `config_repo.go`: `UserConfig` (`DefaultStyleID *string`) + `ConfigRepository` /
    `NewConfigRepository` — `GetByUser`, `Upsert` (`ON CONFLICT (user_id)`).
  - Зависимости: `github.com/jackc/pgx/v5 v5.7.4` (pgxpool) и `github.com/pashagolub/pgxmock/v4 v4.9.0`
    (тесты). pgx зафиксирован на v5.7.4: pgxmock v4.9.0 (последний релиз) не реализует методы
    `Rows.TypeMap` и `BatchResults.Tx`, добавленные в pgx позже (с v5.12.0 не собирается).
  - Тесты: `pool_test.go` (env, валидация, недоступный хост), `user_repo_test.go`,
    `style_repo_test.go`, `model_repo_test.go`, `config_repo_test.go` — pgxmock (regexp-матчинг SQL,
    проверка аргументов, маппинг строк, `ErrNotFound`); покрытие `internal/db` — 96.4%.
- **`internal/rediskeys`** — создан «авансом» на шаге 3, сверх объёма шага; признан верным и
  оставлен как есть: `SessionPrefix = "session:"` + `Session(token)` → `session:{token}`, тесты —
  `rediskeys_test.go`. Фактическое использование — **шаги 5/8** (создание/удаление сессии в
  `data-service`, чтение в middleware `api`); сейчас пакет не подключён ни одним бинарём.
  **Не удалять, не переделывать, не переносить** — он соответствует контракту Redis
  `session:{token}` → `user_id`.

### Сделано (шаг 4)
- `internal/users` — доменный слой пользователей (без gRPC, без сессий, без HTTP):
  - `errors.go`: доменные сентинелы `ErrInvalidEmail`, `ErrInvalidPassword` (пароль < 8),
    `ErrEmailTaken`, `ErrInvalidCredentials` (неверный email или пароль — что именно, не раскрывается),
    `ErrNotFound`, `ErrInvalidStyle`; сравнивать через `errors.Is`.
  - `password.go`: `hashPassword(password) (string, error)` и `checkPassword(hash, password) bool`
    поверх bcrypt **cost 12** (`bcryptCost = 12`); пароль и хэш не логируются.
  - `service.go`: `UserService` + `NewUserService(users db.UserRepository, styles db.StyleRepository,
    configs db.ConfigRepository) *UserService` — `Register`, `Authenticate`, `GetProfile`,
    `UpdateSettings`. `ModelRepository` в `UserService` **не передаётся** (модели — этап 5).
  - Валидация (`normalizeEmail`, `validatePassword`): email — обрезка пробелов по краям, не пустой,
    ≤ 254 байт, `net/mail.ParseAddress` (адрес целиком, без display-name), в домене есть точка;
    пароль — ≥ 8 байт (`ErrInvalidPassword`); `name` **опционален** — пустая строка допустима.
  - Pre-check дубля email **не делаем**: источник истины — unique-ограничение БД; ошибка PostgreSQL
    `23505` мапится в `ErrEmailTaken`, `23503` (FK `config.default_style_id` → `styles`) — в
    `ErrInvalidStyle`. Маппинг `pgconn.PgError` (`pgErrorCode` через `errors.As`, работает и для
    обёрнутых репозиторием ошибок) — здесь, в `internal/users`.
  - `UpdateSettings` — **без транзакции** (ограничение этапа 4): `styles.GetByID` (нет → `ErrInvalidStyle`)
    → `users.Update` (нет → `ErrNotFound`) → `configs.Upsert` (только если `defaultStyleID != nil`;
    `nil` — стиль не меняется). Ошибка второго вызова возвращается вызывающему, но `name`/`about`
    к этому моменту уже обновлены — частичное обновление возможно.
  - Тесты: `fakes_test.go` — ручные fake-структуры `db.UserRepository` / `db.StyleRepository` /
    `db.ConfigRepository` (без новых зависимостей); `service_test.go` (Register, Authenticate,
    GetProfile, UpdateSettings — успех, валидация, `23505`/`23503`, ошибки БД, `nil`-стиль);
    `password_test.go` (bcrypt cost 12, соль, несовпадение). Покрытие `internal/users` — 100%.
- `go.mod`: `golang.org/x/crypto` переведён в прямые зависимости (bcrypt).

### Не реализовано (шаги 5+ этапа 4)
- Сервис `data-service` (gRPC-сервер) с запуском миграций при старте (подключение готового
  `internal/rediskeys` — шаги 5/8, см. «Сделано (шаг 3)»).
- Аутентификация в `api`: эндпоинты register/login/logout, middleware сессии, cookie `session_id`;
  реальные страницы `/login`, `/register`, `/settings`.
- Секция `smtp` и верификация email — позже (мини-этап 5x / этап 5).

## Жёсткие правила
1. НЕ выходи за рамки этапа. Спорное — вынеси в "Вопросы" в конце ответа.
2. НЕ меняй публичные контракты (эндпоинты, схемы Kafka-сообщений, ключи Redis) без явного согласования.
3. Все секреты — через env. Никаких ключей в коде/репозитории.
4. Любой внешний вызов (AI API, Kafka, Redis, PG) — с таймаутом и обработкой ошибки.
5. Код — минимально достаточный. Понятность > оптимизация.
6. Форматируй Go через gofmt, JS/TS — oxlint (`npm run lint` в `frontend/`).
7. Каждый этап завершается рабочим docker-compose up и проверяемым сценарием.
8. Тесты обязательны для новых хендлеров/логики. Покрытие — не менее 60% для новых пакетов.

## Контракты (обновлять по мере развития)

### HTTP (этап 3: без изменений)
- POST /api/generate — принять `{prompt, api_key}` (поля `client_id`/`params` появятся позже),
  вернуть `202 {task_id}`.
  - Порядок: валидация → проверка `default_model` → `Set(pending)` в Redis → `Publish` в Kafka → `202`.
  - Ошибки: `400` (`invalid json` / `api_key is required` / `prompt is required`);
    `500` (`default model is not configured` / `failed to save task status` / `failed to publish task`).
- GET /api/status/{task_id} — вернуть статус `{status: "pending"|"done"|"error", data, error}`.
  - `statusResponse` содержит опциональное поле `error` (`json:"error,omitempty"`), заполняется при `status="error"`.
  - `data` (omitempty) — текст ответа при `status="done"`; `404 {error: "task not found"}` для неизвестной задачи;
    `500 {error: "failed to load task status"}` при сбое Redis.
- Конфигурация `config.json` — разделы `server` (включая `cors_allowed_origins`), `ai`, `models`,
  `default_model`, `kafka`, `redis`. CORS-middleware (`github.com/go-chi/cors`) использует
  `server.cors_allowed_origins` (для dev-фронта `["http://localhost:5173"]`); в prod за одним
  origin (Nginx) CORS не требуется.

### Kafka (этап 3)
- Топик `requests`: 3 партиции, replication factor 1, создаётся `kafka-init`
  (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`, продюсер `AllowAutoTopicCreation: false`).
- Retention топика `requests`: `retention.ms` = `kafka.retention_ms` (3600000 — 1 час) и
  `retention.bytes` = `kafka.retention_bytes` (1073741824 — 1 ГБ на партицию); синхронно с
  Redis TTL (`redis.ttl_seconds` = 3600). Применяется `kafka-init` через
  `kafka-configs.sh --alter --add-config` (идемпотентно, обновляет и существующий топик).
- Ключ сообщения — `task_id` (`Balancer: Hash`, все сообщения задачи в одну партицию);
  значение — JSON `{task_id, prompt, api_key}`.
  - `api_key` в сообщении — **временно, до этапа 5** (авторизация/защищённое хранение ключей).
- Продюсер: `RequiredAcks: RequireAll`, `Async: false` (ждём ack), таймаут `kafka.write_timeout_seconds`.
- Консюмер: группа `workers` (`kafka.group_id`), `StartOffset: FirstOffset`, ручной коммит
  (`CommitInterval: 0`), at-least-once: коммит только после успешной записи статуса;
  битый JSON логируется и коммитится (отбрасывается).

### Redis (этап 3)
- `status:{task_id}` — JSON `{status, data?, error?}` (`omitempty`), TTL = `redis.ttl_seconds` (3600).
  `pending` пишет `api`, `done`/`error` — `worker`; читает `api`. Отсутствие ключа → `404`.
  Таймауты: `redis.timeout_seconds` (клиент), `redis.write_timeout_seconds` (запись статуса воркером).
- `session:{token}` → `user_id`, TTL из `config.json` (7 дней) — этап 4 (см. раздел «Текущий этап: 4»).
  Пишет/удаляет `data-service`, читает `api` (middleware). Константы ключей — `internal/rediskeys`
  (`SessionPrefix`/`Session`; пакет создан авансом на шаге 3, подключение — шаги 5/8).

### gRPC data-service (этап 4)

Контракт — [`proto/data.proto`](proto/data.proto): пакет `lumenkey.data.v1`,
`go_package = "lumenkey/internal/pb;pb"`, Go-код — `internal/pb/`. Транспорт — gRPC **без TLS**
(внутренняя docker-сеть). Детали полей — в proto-файле.

| Метод | Запрос | Ответ |
|-------|--------|-------|
| `Register` | `email`, `password`, `name` | `user_id` |
| `Login` | `email`, `password` | `token`, `user_id` |
| `Logout` | `token` | — |
| `GetProfile` | `user_id` | `user_id`, `email`, `name`, `about`, `email_verified`, `default_style_id` |
| `UpdateSettings` | `user_id`, `name`, `about`, `default_style_id` | — |

Методы этапа 5 (`GetDialogContext`, `SaveMessage` и т.п.) в контракт не входят.

### internal/users (этап 4, шаг 4)

`NewUserService(users db.UserRepository, styles db.StyleRepository, configs db.ConfigRepository) *UserService`
(пакет `lumenkey/internal/users`; `ModelRepository` не передаётся — этап 5):

| Метод | Поведение |
|-------|-----------|
| `Register(ctx, email, password, name string) (uuid.UUID, error)` | валидация email/пароля → bcrypt cost 12 → `users.Create`; `23505` → `ErrEmailTaken` |
| `Authenticate(ctx, email, password string) (*db.User, error)` | `users.GetByEmail` (нет → `ErrInvalidCredentials`) → bcrypt-сверка (не совпало → `ErrInvalidCredentials`) |
| `GetProfile(ctx, userID uuid.UUID) (*db.User, error)` | `users.GetByID`; нет → `ErrNotFound` |
| `UpdateSettings(ctx, userID uuid.UUID, name, about string, defaultStyleID *string) error` | `styles.GetByID` (нет → `ErrInvalidStyle`) → `users.Update` (нет → `ErrNotFound`) → `configs.Upsert` (только при `defaultStyleID != nil`); без транзакции |

Доменные ошибки (сентинелы, `errors.Is`): `ErrInvalidEmail`, `ErrInvalidPassword`, `ErrEmailTaken`,
`ErrInvalidCredentials`, `ErrNotFound`, `ErrInvalidStyle`. Прочие ошибки БД возвращаются обёрнутыми
(`fmt.Errorf("...: %w", err)`), не маскируются под доменные. Пароль и хэш не логируются.

### PostgreSQL (этап 4)

Сервис `postgres` в `docker-compose.yaml`: образ `postgres:16-alpine`, том `pgdata:/var/lib/postgresql/data`,
порт `5432:5432` (dev-отладка), healthcheck `pg_isready -U ${POSTGRES_USER} -d ${POSTGRES_DB}`
(interval 5s, timeout 3s, retries 10), `restart: unless-stopped`.
Учётные данные — только из `.env` (`POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`; шаблон — `.env.example`),
в `config.json` пароля нет.

Подключение — секция `postgres` в `config.json`: `host` (`postgres`), `port` (5432), `db` (`lumenkey`),
`sslmode` (`disable`). **Секция опциональна**: `config.Load` не падает, если её нет
(`api`/`worker` PostgreSQL не используют); если секция задана частично — ошибка валидации.
Пользователь/пароль в DSN берутся из env `POSTGRES_USER`/`POSTGRES_PASSWORD` (шаг 6).

Миграции — `migrations/` (golang-migrate, применяет `data-service` при старте — шаг 6):

- `0001_init.up.sql` / `0001_init.down.sql` — расширение `citext`, таблицы `users`, `styles`, `models`,
  `config`, `dialogs`, `messages`; down сносит таблицы в обратном порядке и удаляет `citext`.
- `0002_seed.up.sql` / `0002_seed.down.sql` — сид `styles` (`neutral`, `formal`, `friendly`)
  через `ON CONFLICT (id) DO NOTHING` (идемпотентно).
- `0003_indexes.up.sql` / `0003_indexes.down.sql` — индексы под будущие тяжёлые запросы (этап 5):
  `idx_dialogs_user_created (user_id, created_at DESC)` — диалоги пользователя (свежие сверху),
  `idx_messages_dialog_created (dialog_id, created_at ASC)` — лента сообщений диалога (по порядку);
  `models(user_id)` отдельно не индексируется — покрыт префиксом `user_id` из
  `UNIQUE (user_id, model_code)`.

Схема (детали — в SQL):

- `users`: `id UUID PK DEFAULT gen_random_uuid()`, `email CITEXT UNIQUE NOT NULL` (регистр не важен),
  `password_hash`, `name`/`about` (пустые строки по умолчанию), `email_verified DEFAULT false`,
  `created_at`/`updated_at TIMESTAMPTZ DEFAULT now()`.
- `styles`: `id TEXT PK` (`neutral` / `formal` / `friendly`), `name`, `directive`.
- `models`: `id UUID PK`, `user_id` → `users` (`ON DELETE CASCADE`), `key` — **nullable**, шифрованный
  AES-GCM (в открытом виде не хранить; реализация — этап 5), `model_code`, `ai_name`,
  `style_id` → `styles`, `UNIQUE (user_id, model_code)`.
- `config`: `user_id UUID PK` → `users` (`ON DELETE CASCADE`), `default_style_id` → `styles`.
- `dialogs`: `id UUID PK`, `user_id` → `users` (`ON DELETE CASCADE`), `title`, `model_code` (строка),
  `style_id` → `styles`, `tokens INTEGER DEFAULT 0`, `created_at`.
- `messages`: `id UUID PK`, `dialog_id` → `dialogs` (`ON DELETE CASCADE`), `author`, `text`, `created_at`.

Справочник моделей — в `config.json` (seed моделей в БД **не делаем**); таблица `models` в БД —
пользовательские связки «пользователь + модель».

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