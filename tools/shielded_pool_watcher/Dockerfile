# Build stage
FROM golang:1.25-alpine@sha256:8d22e29d960bc50cd025d93d5b7c7d220b1ee9aa7a239b3c8f55a57e987e8d45 AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o shielded_pool_watcher .

# Final stage
FROM alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc

RUN apk --no-cache add ca-certificates tzdata \
    && addgroup -S watcher && adduser -S -G watcher watcher

WORKDIR /app

RUN mkdir -p data logs && chown -R watcher:watcher /app

COPY --from=builder --chown=watcher:watcher /app/shielded_pool_watcher .

USER watcher

ENTRYPOINT ["./shielded_pool_watcher"]
