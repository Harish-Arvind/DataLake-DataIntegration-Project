.PHONY: up down init demo bench test test-unit test-api test-e2e logs ps lint fmt clean

up:
	docker compose up -d --build

down:
	docker compose down

# Waits for every service healthcheck to pass, then prints a readiness report.
# Buckets (raw/staging/models), the curated schema, and the Airflow admin
# user are all created automatically by `docker compose up` (minio-init,
# postgres-init scripts, airflow-init) — this target just confirms it worked.
init:
	docker compose exec -T api python scripts/wait_for_healthy.py

# Loads the committed sample CSV + triggers one full pipeline pass so data
# appears in raw, staging, and curated within ~2 minutes.
demo:
	docker compose exec -T api python scripts/seed_demo.py

bench:
	docker compose exec -T api python scripts/benchmark.py

test: test-unit test-api

test-unit:
	docker compose run --rm --no-deps api pytest tests/unit -v

test-api:
	docker compose run --rm api pytest tests/api -v

test-e2e:
	docker compose exec -T api pytest tests/e2e -v

logs:
	docker compose logs -f --tail=200

ps:
	docker compose ps

lint:
	docker compose run --rm --no-deps api ruff check src api scripts tests airflow/dags
	docker compose run --rm --no-deps api black --check src api scripts tests airflow/dags

fmt:
	docker compose run --rm --no-deps api ruff check --fix src api scripts tests airflow/dags
	docker compose run --rm --no-deps api black src api scripts tests airflow/dags

clean:
	docker compose down -v
