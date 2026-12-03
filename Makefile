SHELL := /bin/bash
PWD := $(shell pwd)

up:
	COMPOSE_HTTP_TIMEOUT=300 docker compose -f docker-compose.yaml up --build --remove-orphans --detach
	docker compose -f docker-compose.yaml logs --follow
.PHONY: up

down:
	docker compose -f docker-compose.yaml stop -t 5
	docker compose -f docker-compose.yaml down -v --remove-orphans
	$(MAKE) clean-state
.PHONY: down

# Los archivos de estado los crean los contenedores como root: se borran desde un contenedor.
clean-state:
	@if [ -d data/state ]; then docker run --rm -v "$(PWD)/data/state:/state" busybox:latest sh -c 'rm -rf /state/*'; fi
.PHONY: clean-state

logs:
	docker compose -f docker-compose.yaml logs
.PHONY: logs

setup-hooks:
	git config core.hooksPath .githooks
	chmod +x .githooks/pre-commit
.PHONY: setup-hooks

install-tools:
	go install golang.org/x/tools/cmd/goimports@latest
.PHONY: install-tools

MODULE := TA050-sistemas-distribuidos-wikipedia-article-analysis

fmt:
	@if command -v goimports >/dev/null 2>&1; then \
		echo "Formateando proyecto con goimports..."; \
		goimports -local $(MODULE) -w .; \
	elif [ -x "$$HOME/go/bin/goimports" ]; then \
		echo "Formateando proyecto con goimports..."; \
		"$$HOME/go/bin/goimports" -local $(MODULE) -w .; \
	elif command -v gofmt >/dev/null 2>&1; then \
		echo "Formateando proyecto con gofmt..."; \
		gofmt -s -w .; \
	else \
		echo "Error: no se encontró ni goimports ni gofmt." >&2; \
		exit 1; \
	fi
.PHONY: fmt

ROWS ?= 50
CLIENTS ?= 3
VOLUME ?=
ORACLE ?= auto
INPUT_MODE ?= volume
COMPOSE_FILE ?= docker-compose.yaml
TIMEOUT ?= 1200
EXTRA_ARGS ?=

benchmark:
	@if [ -n "$(VOLUME)" ]; then \
		python3 scripts/benchmark_runner.py --volume $(VOLUME) --clients $(CLIENTS) --oracle $(ORACLE) --input-mode $(INPUT_MODE) --compose-file $(COMPOSE_FILE) --timeout $(TIMEOUT) $(EXTRA_ARGS); \
	else \
		python3 scripts/benchmark_runner.py --rows $(ROWS) --clients $(CLIENTS) --oracle $(ORACLE) --input-mode $(INPUT_MODE) --compose-file $(COMPOSE_FILE) --timeout $(TIMEOUT) $(EXTRA_ARGS); \
	fi
.PHONY: benchmark

DUPLICATE_SEND_PROB_TEST ?= 0.2

# Escenario de duplicación de mensajes: corre el benchmark y compara contra el oráculo.
duplicate-test:
	DUPLICATE_SEND_PROB=$(DUPLICATE_SEND_PROB_TEST) $(MAKE) benchmark
.PHONY: duplicate-test

prepare-expected:
	@if [ -n "$(VOLUME)" ]; then \
		python3 scripts/benchmark_runner.py --volume $(VOLUME) --clients $(CLIENTS) --oracle generate --input-mode $(INPUT_MODE) --compose-file $(COMPOSE_FILE) $(EXTRA_ARGS) --skip-docker; \
	else \
		python3 scripts/benchmark_runner.py --rows $(ROWS) --clients $(CLIENTS) --oracle generate --input-mode $(INPUT_MODE) --compose-file $(COMPOSE_FILE) $(EXTRA_ARGS) --skip-docker; \
	fi
.PHONY: prepare-expected



