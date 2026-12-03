FROM golang:1.27 AS builder

WORKDIR /build/

COPY go.mod go.sum ./
RUN go mod download

COPY src/common ./src/common
COPY src/health_checker ./src/health_checker
COPY src/workers/result_aggregator/aggregator.go ./src/workers/result_aggregator/
COPY src/workers/result_aggregator/q5_result_aggregator/ ./src/workers/result_aggregator/q5_result_aggregator

RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 GOOS=linux go build -o bin/q5_result_aggregator ./src/workers/result_aggregator/q5_result_aggregator

FROM busybox:latest
COPY --chmod=0755 --from=builder /build/bin/q5_result_aggregator /result_aggregator/q5_result_aggregator
ENTRYPOINT ["./result_aggregator/q5_result_aggregator"]
