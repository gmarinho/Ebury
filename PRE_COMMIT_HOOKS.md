# Pre-commit Hooks

This project uses pre-commit hooks for automated code quality checks before commits.

## What's Configured

- **Python (Airflow)**: Ruff linter and formatter
- **SQL (dbt)**: SQLFluff with PostgreSQL/dbt templater
- **dbt**: Model description and column documentation checks
- **General**: YAML validation, trailing whitespace, large file prevention

## Setup

```bash
uv sync
source .venv/bin/activate
pre-commit install
```

## Usage

```bash
# Automatic on commit
git commit -m "message"

# Manual run on all files
pre-commit run --all-files

# Skip if needed
git commit --no-verify
```

## Configuration

- `.pre-commit-config.yaml` - Hook definitions
- `.sqlfluff` - SQL linting rules
- `pyproject.toml` - Ruff configuration
