# Единая точка входа в проект. `make help` печатает список целей.
# Путь к compose-файлу берётся из COMPOSE_FILE в .env.
.DEFAULT_GOAL := help
SHELL := /bin/bash

COMPOSE := docker compose
UV := uv

##@ Инфраструктура

up: .env ## Поднять стек целиком
	$(COMPOSE) up -d
	$(COMPOSE) ps

up-core: .env ## Поднять только хранилище и склад (MinIO + ClickHouse)
	$(COMPOSE) up -d minio clickhouse
	$(COMPOSE) ps

down: ## Остановить стек, тома сохранить
	$(COMPOSE) down

ps: ## Показать состояние сервисов и их healthcheck
	$(COMPOSE) ps

logs: ## Хвост логов всех сервисов (make logs S=clickhouse — одного)
	$(COMPOSE) logs -f --tail=100 $(S)

clean: ## Снести стек вместе с томами и локальными артефактами сборки
	$(COMPOSE) down -v --remove-orphans
	rm -rf .pytest_cache .mypy_cache .ruff_cache dbt/target dbt/logs dbt/dbt_packages
	find . -type d -name __pycache__ -prune -exec rm -rf {} +

##@ Разработка

install: ## Создать venv и поставить зависимости (включая dev)
	$(UV) sync --all-groups

fmt: ## Отформатировать код (ruff format + автофиксы импортов)
	$(UV) run ruff format src tests
	$(UV) run ruff check --fix src tests

lint: ## Проверить стиль без изменения файлов
	$(UV) run ruff format --check src tests
	$(UV) run ruff check src tests

typecheck: ## Прогнать mypy --strict по пакету labor_market
	$(UV) run mypy

test: ## Прогнать тесты с покрытием (без сетевых вызовов)
	$(UV) run pytest --cov --cov-report=term-missing

test-integration: .env ## Тесты против живого MinIO (нужен make up-core)
	set -a && . ./.env && set +a && $(UV) run pytest -m integration -q

check: lint typecheck test ## Всё, что гоняет CI

##@ Данные

DATE ?= $(shell date +%F)
# Готовая партиция пропускается по умолчанию; FLAGS="--force" перезаливает.
FLAGS ?=
# Какие команды гонит backfill за каждую дату.
TARGETS ?= ingest fx

ingest: .env ## Забрать вакансии за дату в bronze (make ingest DATE=2026-08-27)
	set -a && . ./.env && set +a && $(UV) run labor-market ingest --date $(DATE) $(FLAGS)

fx: .env ## Забрать курсы Нацбанка РК за дату (make fx DATE=2026-08-27)
	set -a && . ./.env && set +a && $(UV) run labor-market fx --date $(DATE) $(FLAGS)

backfill: .env ## Прогнать диапазон дат (make backfill START=2026-07-28 END=2026-08-27)
	set -a && . ./.env && set +a && \
	START=$(START) END=$(END) TARGETS="$(TARGETS)" FLAGS="$(FLAGS)" \
	scripts/backfill.sh

##@ Прочее

.env: ## Создать .env из шаблона, если его нет
	test -f .env || (cp .env.example .env && echo "создан .env из .env.example")

help: ## Показать этот список
	@awk 'BEGIN {FS = ":.*##"; printf "\nЦели:\n"} \
	/^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2 } \
	/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

.PHONY: up up-core down ps logs clean install fmt lint typecheck test test-integration check ingest fx backfill help
