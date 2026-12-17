FROM golang:1.26-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/raftkv ./cmd/raftkv

FROM alpine:3.21

RUN apk add --no-cache ca-certificates wget
WORKDIR /app
COPY --from=builder /out/raftkv /usr/local/bin/raftkv

VOLUME ["/data"]
EXPOSE 8080 9000

ENTRYPOINT ["/usr/local/bin/raftkv"]
