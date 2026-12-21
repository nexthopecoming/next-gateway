# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder

WORKDIR /src

RUN apk add --no-cache git ca-certificates tzdata

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=none
ARG BUILD_DATE=unknown

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath \
      -ldflags "-s -w \
        -X github.com/nexthopecoming/next-gateway/internal/version.Version=${VERSION} \
        -X github.com/nexthopecoming/next-gateway/internal/version.Commit=${COMMIT} \
        -X github.com/nexthopecoming/next-gateway/internal/version.Date=${BUILD_DATE}" \
      -o /out/next-gateway ./cmd/gateway

FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata \
    && adduser -D -u 10001 -H gateway

WORKDIR /app

COPY --from=builder /out/next-gateway /app/next-gateway
COPY configs /app/configs

USER gateway

EXPOSE 8080

ENTRYPOINT ["/app/next-gateway"]
