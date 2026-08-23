.PHONY: install install-e2e test test-postgres distributed-e2e lint type ci e2e docs-build clean

install:
	uv venv --python 3.12
	. .venv/bin/activate && uv pip install -e ".[dev,voussoir]"

install-e2e:
	. .venv/bin/activate && uv pip install -e ".[dev,voussoir,voussoir-e2e]"

test:
	.venv/bin/pytest -m "not postgres" --no-cov

# Opt-in Postgres coverage: requires Docker (testcontainers); the affected
# tests skip automatically when it's unavailable. Under Colima (and some
# rootless daemons) testcontainers' Ryuk reaper can't mount the Docker
# socket, so we disable it there.
test-postgres:
	TESTCONTAINERS_RYUK_DISABLED=true .venv/bin/pytest -m postgres --no-cov -v

ci:
	.venv/bin/ruff check src/impost tests
	.venv/bin/ruff format --check src/impost tests
	.venv/bin/mypy src/impost
	.venv/bin/pytest -m "not e2e and not postgres" --cov=impost --cov-report=term-missing

# Local distributed e2e driver (no pytest): boots a disposable Postgres via
# testcontainers, migrates to head, and runs the 4.2 multi-host scenarios with
# real worker + coordinator subprocesses. Set IMPOST_TEST_POSTGRES_DSN to test
# against an existing Postgres instead.
distributed-e2e:
	.venv/bin/python scripts/distributed_e2e.py

# TESTCONTAINERS_RYUK_DISABLED mirrors test-postgres: several e2e cases boot a
# Postgres via testcontainers, and without this they skip silently on Colima
# (and other rootless daemons) because Ryuk can't mount the Docker socket.
# Silent skips are how the multi-host coordinator cases went unrun.
e2e:
	TESTCONTAINERS_RYUK_DISABLED=true .venv/bin/pytest -m e2e --no-cov -v

lint:
	.venv/bin/ruff check src/impost tests
	.venv/bin/ruff format --check src/impost tests

type:
	.venv/bin/mypy src/impost

docs-build:
	.venv/bin/mkdocs build --strict

clean:
	rm -rf .venv site dist .coverage .pytest_cache .mypy_cache .ruff_cache
