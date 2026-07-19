COMPOSE := docker compose

.PHONY: up down clean lint typecheck test verify logs

up:
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down --remove-orphans

clean:
	$(COMPOSE) down -v --remove-orphans

lint:
	$(COMPOSE) run --rm --no-deps tests ruff check .

typecheck:
	$(COMPOSE) run --rm --no-deps tests mypy app services tests

test:
	$(COMPOSE) run --rm tests pytest -n auto

verify:
	$(MAKE) clean
	$(MAKE) up
	$(MAKE) lint
	$(MAKE) typecheck
	$(MAKE) test

logs:
	$(COMPOSE) logs --tail=200
