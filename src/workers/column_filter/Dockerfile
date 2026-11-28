FROM golang:1.27 AS builder

WORKDIR /build/

COPY go.mod go.sum ./
RUN go mod download

COPY src/common ./src/common
COPY src/health_checker ./src/health_checker
COPY src/workers/column_filter ./src/workers/column_filter

RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 GOOS=linux go build -o bin/column_filter ./src/workers/column_filter

FROM busybox:latest
COPY --from=builder /build/bin/column_filter /column_filter
ENTRYPOINT ["./column_filter"]