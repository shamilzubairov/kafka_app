# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder
WORKDIR /app

# Сначала только зависимости — этот слой закэшируется
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download && go mod verify

# Затем код
COPY main.go ./
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /auth-service .

FROM alpine:3.20
RUN adduser -D -u 1001 appuser
WORKDIR /app
COPY --from=builder --chown=1001:0 /auth-service .

EXPOSE 8081
USER 1001
ENTRYPOINT ["/app/auth-service"]