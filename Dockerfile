# syntax=docker/dockerfile:1

# --- ЭТАП 1: Базовый образ и зависимости (кэшируется навсегда) ---
FROM golang:1.26-bookworm AS deps

# Устанавливаем C-компилятор (нужен для CGO)
# RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Копируем ТОЛЬКО файлы зависимостей
COPY go.mod go.sum ./

# BuildKit-кэш для артефактов компиляции Go и модулей. 
# BuildKit директива syntax=docker/dockerfile:1
# Этот слой закэшируется, пока вы не измените go.mod
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

# --- ЭТАП 2: Сборка вашего кода (выполняется при каждом изменении .go) ---
FROM deps AS builder
# Копируем остальной исходный код
COPY . .

# Передаем имя сервиса при сборке (producer или consumer)
ARG SERVICE_NAME

# Включаем CGO_ENABLED=1 (библиотека confluent-kafka-go поставляется со встроенным librdkafka)
# Используем кэш компилятора (GOCACHE) — это критично для скорости сборки librdkafka
# Флаг -ldflags="-s -w" удаляет из скомпилированного бинарника отладочную информацию и таблицы символов, уменьшая размер файла на 20–30%.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 GOOS=linux go build -ldflags="-s -w" -o /app/service ./cmd/${SERVICE_NAME}

# --- ЭТАП 3: Финальный лёгкий образ для запуска ---
FROM debian:bookworm-slim

# Устанавливаем корневые сертификаты (нужны для TLS/SASL подключения к Kafka)
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    # debian:bookworm-slim по умолчанию контейнер запускается от пользователя root.
    # права ограниченного appuser, а не root
    # -r (system user) — создаёт системного пользователя.
    # -u 1001 (UID)— числовой идентификатор пользователя
    && useradd -r -u 1001 -g root appuser

WORKDIR /app
COPY --from=builder --chown=1001:0 /app/service .

CMD ["./service"]
