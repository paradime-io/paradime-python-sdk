lint:
	black .
	isort .
	ruff check . --fix
	flake8 .

test:
	pytest tests

verify:
	black --check .
	isort --check-only .
	mypy . --exclude dist
	ruff check .
	flake8 .
	pytest tests

.PHONY: verify-lowest
verify-lowest:
	python3 -c 'import tomllib; p = tomllib.load(open("pyproject.toml", "rb")); print(*p["project"]["dependencies"], *[d for d in p["dependency-groups"]["dev"] if d.startswith("pytest>")], sep="\n")' | \
	uv run --resolution lowest-direct --no-project --isolated --with-editable . --with-requirements - python -m pytest tests
