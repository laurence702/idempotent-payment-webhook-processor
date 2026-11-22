# payment-webhook-processor
SHELL := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help bootstrap preflight up down migrate test-fast test lint hygiene verify clean

help:  ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
	  | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

bootstrap:  ## Create .env (with a generated signing secret) and install deps
	@if [ ! -f .env ]; then cp .env.example .env; echo "created .env"; fi
	@if grep -q '<generated-by-make-bootstrap>' .env; then \
	  s=$$(python3 -c 'import secrets; print(secrets.token_hex(32))'); \
	  if sed --version >/dev/null 2>&1; then sed -i "s|<generated-by-make-bootstrap>|$$s|" .env; \
	  else sed -i '' "s|<generated-by-make-bootstrap>|$$s|" .env; fi; \
	  echo "generated WEBHOOK_SECRETS"; fi
	uv sync --frozen

preflight:  ## Check tools, ports and docker before anything runs
	@./scripts/preflight.sh

up:  ## Start postgres and localstack
	docker compose --env-file .env up -d --wait

down:  ## Stop everything
	docker compose --env-file .env down

migrate:  ## Apply migrations/*.sql in order
	@echo "TODO(S3): apply migrations (psql loop or tiny runner)"; exit 1

test-fast:  ## Unit tests only (no docker, no network)
	uv run pytest

test:  ## Unit + integration (needs `make up`)
	uv run pytest -m "not slow"

lint:  ## ruff check and format check
	uv run ruff check .
	uv run ruff format --check .

hygiene:  ## Publish-safety scan: no private or secret-shaped content tracked
	@./scripts/hygiene.sh

verify:  ## Done-check: must exit 0 only on a real end-to-end pass (S10)
	@./scripts/verify.sh

clean:  ## Remove caches (never touches docs/ or .env)
	rm -rf .pytest_cache .ruff_cache verify-report load/results
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
