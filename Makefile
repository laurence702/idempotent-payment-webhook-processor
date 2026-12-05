# payment-webhook-processor
SHELL := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help bootstrap preflight up down migrate prune test-fast test tf-check lint hygiene verify clean

help:  ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
	  | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

bootstrap:  ## Create .env (generated signing secret and database password) and install deps
	@if [ ! -f .env ]; then cp .env.example .env; echo "created .env"; fi
	@if grep -q '<generated-by-make-bootstrap>' .env; then \
	  s=$$(python3 -c 'import secrets; print(secrets.token_hex(32))'); \
	  if sed --version >/dev/null 2>&1; then sed -i "s|<generated-by-make-bootstrap>|$$s|" .env; \
	  else sed -i '' "s|<generated-by-make-bootstrap>|$$s|" .env; fi; \
	  echo "generated WEBHOOK_SECRETS"; fi
	@if grep -q '<local-dev-password>' .env; then \
	  pw=$$(python3 -c 'import secrets; print(secrets.token_hex(16))'); \
	  if sed --version >/dev/null 2>&1; then sed -i "s|<local-dev-password>|$$pw|g" .env; \
	  else sed -i '' "s|<local-dev-password>|$$pw|g" .env; fi; \
	  echo "generated POSTGRES_PASSWORD (also used in DATABASE_URL)"; fi
	uv sync --frozen

preflight:  ## Check tools, ports and docker before anything runs
	@./scripts/preflight.sh

up:  ## Start postgres and localstack
	docker compose --env-file .env up -d --wait

down:  ## Stop everything
	docker compose --env-file .env down

migrate:  ## Apply migrations/*.sql in order
	PYTHONPATH=src uv run python -m webhook_processor.migrate

prune:  ## Delete applied events and quarantine rows older than DAYS (default 90, minimum 30)
	PYTHONPATH=src uv run python -m webhook_processor.prune --older-than-days $(or $(DAYS),90)

test-fast:  ## Unit tests only (no docker, no network)
	uv run pytest

test:  ## Unit + integration (needs `make up`)
	uv run pytest -m "not slow and not terraform"

tf-check:  ## Terraform fmt, validate, then apply/compare/destroy on LocalStack (needs `make up`)
	terraform -chdir=infra/terraform fmt -check -recursive
	terraform -chdir=infra/terraform init -input=false -lockfile=readonly >/dev/null
	terraform -chdir=infra/terraform validate
	uv run pytest -m terraform

lint:  ## ruff check and format check
	uv run ruff check .
	uv run ruff format --check .

hygiene:  ## Publish-safety scan: no private or secret-shaped content tracked
	@./scripts/hygiene.sh

verify:  ## Done-check: exits 0 only on a real end-to-end pass (records each run in verify-report/runs/)
	@./scripts/verify.sh

clean:  ## Remove caches (keeps docs/, .env and verify-report/runs/)
	rm -rf .pytest_cache .ruff_cache load/results infra/terraform/.terraform
	[ ! -d verify-report ] || find verify-report -mindepth 1 -maxdepth 1 ! -name runs -exec rm -rf {} +
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
