FROM golang:1.27.4-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS=linux
ARG TARGETARCH=arm64
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/tomato-api ./cmd/server

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata curl && adduser -D -u 10001 appuser
WORKDIR /app
COPY --from=builder /out/tomato-api /app/tomato-api
COPY migrations /app/migrations
USER appuser
EXPOSE 8080
ENV GOMEMLIMIT=300MiB
HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8080/readyz || exit 1
ENTRYPOINT ["/app/tomato-api"]
