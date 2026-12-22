.PHONY: clean-pyc clean-build docs clean install ty check

clean: clean-build clean-pyc clean-test

clean-build:
	rm -fr build/
	rm -fr dist/
	rm -fr .eggs/
	find . -name '*.egg-info' -exec rm -fr {} +
	find . -name '*.egg' -exec rm -f {} +

clean-pyc:
	find . -name '*.pyc' -exec rm -f {} +
	find . -name '*.pyo' -exec rm -f {} +
	find . -name '*~' -exec rm -f {} +
	find . -name '__pycache__' -exec rm -fr {} +

clean-test:
	rm -fr .tox/
	rm -f .coverage
	rm -fr htmlcov/

# Not enforced yet: CI runs it as a non-blocking job.
ty:
	ty check src/debussy

# Run it in an active virtual environment (uv venv && source .venv/bin/activate).
install:
	uv pip install -e ".[nocloud]" --group dev

# What the "Lint" and "Test" CI jobs run, with the coverage, in an active virtual environment. Run it
# before pushing. CI also runs the suite without Airflow, from uv.lock and end to
# end: docs/testing.md lists every job.
check:
	uv lock --check
	ruff check .
	ruff format --check .
	pytest -q --cov --cov-report=term:skip-covered
