# ============================================================
# Этап 3 (builder): сборка обоих бинарей — api и worker
# ============================================================
FROM golang:1.26-alpine AS builder

# Рабочая директория внутри контейнера-сборщика
WORKDIR /build

# Сначала копируем только go.mod и go.sum — это кешируется Docker'ом.
# Если код изменится, но зависимости — нет, слой с `go mod download` возьмется из кеша.
COPY go.mod go.sum ./
RUN go mod download

# Теперь копируем весь исходный код (cmd/, internal/, web/, config.json).
# .dockerignore исключает .git, тесты, .env и frontend/.
COPY . .

# Собираем оба бинаря: API (cmd/api) и воркер (cmd/worker).
# CGO_ENABLED=0 — статическая сборка (не нужны C-библиотеки в финальном образе).
# GOOS=linux — целевая ОС (сборка может идти и на Windows-хосте).
RUN CGO_ENABLED=0 GOOS=linux go build -o /build/api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -o /build/worker ./cmd/worker

# ============================================================
# target: worker: финальный образ воркера (без HTTP)
# ============================================================
# CA-сертификаты для HTTPS к DeepSeek уже есть в alpine:3.20
# (/etc/ssl/certs/ca-certificates.crt) — apk add не требуется.
FROM alpine:3.20 AS worker

WORKDIR /app

# Бинарь воркера из этапа сборки
COPY --from=builder /build/worker /app/worker

# Статика воркеру не нужна — только конфиг (kafka/redis/ai/models)
COPY config.json /app/config.json

# Порта нет (воркер не слушает сеть) — EXPOSE отсутствует.
# Exec-форма: SIGTERM от `docker stop` идёт прямо в процесс (graceful shutdown).
CMD ["/app/worker"]

# ============================================================
# target: api: финальный образ HTTP API
# ============================================================
# Важно: config.Load("config.json") читает файл относительно рабочей директории.
FROM alpine:3.20 AS api

WORKDIR /app

# Бинарь API из этапа сборки
COPY --from=builder /build/api /app/api

# Статика (web/) и конфиг — API отдаёт фронтенд и читает config.json
COPY web/ /app/web/
COPY config.json /app/config.json

# Открываем порт (информативно, реальный проброс — в docker-compose)
EXPOSE 8080

# Запускаем бинарь (exec-форма: SIGTERM от `docker stop` идёт прямо в процесс)
CMD ["/app/api"]
