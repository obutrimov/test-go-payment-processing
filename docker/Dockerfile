# syntax=docker/dockerfile:1

# Сборка: статические бинарники всех четырёх процессов (CGO_ENABLED=0).
FROM golang:1.26-alpine AS builder

# build-base (gcc, musl-dev) нужен только для go test -race в compose-сервисе
# test (профиль test): race-детектор требует cgo. На бинарники не влияет —
# они собираются с CGO_ENABLED=0 в шаге ниже.
RUN apk add --no-cache build-base

WORKDIR /src

# Кэш модулей — отдельный слой: зависимости скачиваются до копирования
# исходников, поэтому правки кода не пересобирают слой с зависимостями.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# TARGETOS/TARGETARCH подставляются buildkit при кросс-сборке; значения по
# умолчанию — для классического билдера. Переменные задаются в шаге сборки,
# а не ENV, чтобы не попасть в окружение образа (иначе наследовались бы
# сервису test и ломали go test -race).
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -o /out/api ./cmd/api && \
    go build -trimpath -o /out/consumer ./cmd/consumer && \
    go build -trimpath -o /out/relay ./cmd/relay && \
    go build -trimpath -o /out/webhook-receiver ./cmd/webhook-receiver

# Runtime: только готовые бинарники, запуск от nobody.
FROM alpine:3.20

# Корневые CA-сертификаты: relay делает HTTPS-вызовы webhook_url.
RUN apk add --no-cache ca-certificates

COPY --from=builder /out/api /usr/local/bin/api
COPY --from=builder /out/consumer /usr/local/bin/consumer
COPY --from=builder /out/relay /usr/local/bin/relay
COPY --from=builder /out/webhook-receiver /usr/local/bin/webhook-receiver

USER nobody

CMD ["api"]
