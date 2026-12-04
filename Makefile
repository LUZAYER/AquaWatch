SHELL := /bin/bash
export DOCKER_BUILDKIT=1
export COMPOSE_DOCKER_CLI_BUILD=1

.PHONY: build up down test load replay-b replay-c reset lint

build:
	docker compose build

up: build
	docker compose up -d

down:
	docker compose down

test:
	python tests/test_ingest.py && python tests/test_scenarios.py && python tests/validate.py

load:
	python scripts/loadtest.py

replay-b:
	python scripts/replay.py b

replay-c:
	python scripts/replay.py c

reset:
	python scripts/replay.py reset

lint:
	python scripts/lint_wording.py
