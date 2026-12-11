FROM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -buildvcs=false -trimpath -ldflags="-s -w" -o /out/tesla-voice-quic ./cmd/server

FROM debian:bookworm-slim

ENV TZ=Asia/Shanghai \
    QUIC_LISTEN_ADDR=0.0.0.0:18113 \
    QUIC_HEALTH_ADDR=127.0.0.1:18114 \
    QUIC_CERT_FILE=/certs/fullchain.pem \
    QUIC_KEY_FILE=/certs/server.key \
    VOICE_WS_URL=ws://tesla-voice-service:18765/ws

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        ffmpeg \
        tzdata \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/tesla-voice-quic /usr/local/bin/tesla-voice-quic

EXPOSE 18113/udp

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD curl -fsS http://127.0.0.1:18114/healthz >/dev/null

ENTRYPOINT ["/usr/local/bin/tesla-voice-quic"]
