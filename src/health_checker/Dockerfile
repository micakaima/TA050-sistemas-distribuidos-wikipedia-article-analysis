FROM golang:1.27 AS builder

WORKDIR /build/

COPY go.mod go.sum ./
RUN go mod download

COPY src/common ./src/common
COPY src/health_checker ./src/health_checker

RUN CGO_ENABLED=0 GOOS=linux go build -o bin/health_checker ./src/health_checker

FROM alpine:3.20
RUN apk add --no-cache docker-cli

COPY --from=builder /build/bin/health_checker /health_checker
ENTRYPOINT ["./health_checker"]