FROM golang:1.24-alpine AS builder

WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/twidge ./cmd/twidge

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/twidge /usr/local/bin/twidge

VOLUME ["/data"]
EXPOSE 7342

ENV TWIDGE_HTTP_ADDR=:7342 \
    TWIDGE_DATA_DIR=/data

ENTRYPOINT ["/usr/local/bin/twidge"]
