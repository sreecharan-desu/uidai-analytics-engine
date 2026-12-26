# Contributing to Civicflow

Thanks for helping make Civicflow better.

## Reporting bugs and ideas

Open an issue with the bug or feature template. For bugs, include your OS, Python version, the command you ran, and what you expected to happen. Do not paste API keys, personal access tokens, or production CSV dumps.

Security problems go through [SECURITY.md](SECURITY.md), not a public issue.

## Development setup

Requires Python 3.11+.

```sh
python -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

Open [http://127.0.0.1:8000/](http://127.0.0.1:8000/), [http://127.0.0.1:8000/dashboard](http://127.0.0.1:8000/dashboard), or [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs). Those pages do not need `.env`, data.gov.in, GitHub tokens, or Redis.

Docker, if you prefer it:

```sh
cp .env.example .env
docker-compose up --build
```

Leave the secret fields in `.env` blank for a local dashboard.

## Testing

```sh
ruff check .
pytest -q
```

Tests use the tiny synthetic CSVs in `tests/fixtures/` or files they write in a temp directory. They do not call data.gov.in, do not need credentials, and do not write the `dataset-raw` or `dataset-latest` GitHub releases.

To run the cleaning pipeline on those same fixtures without downloading or publishing anything:

```sh
mkdir -p data/datasets
cp tests/fixtures/biometric.csv tests/fixtures/enrollment.csv tests/fixtures/demographic.csv data/datasets/
python scripts/process_data.py
python scripts/check_data_quality.py
```

That writes git-ignored files under `data/`. Never write data under `public/`; everything there is served without authentication. Do not run `scripts/download_full_data.py`, `scripts/download_raw_from_github.py`, or `scripts/upload_to_github.py` unless you are a maintainer with the matching secrets.

## Pull requests

- Keep changes focused, and describe what you changed and how you tested it.
- Follow the existing style: Python, FastAPI, pandas, no extra services for local work.
- `ruff check .` and `pytest -q` must pass.
- Keep production secrets, release uploads, and live data.gov.in calls out of contributor workflows.
- Update `CHANGELOG.md` under Unreleased when the change is visible to users.

By contributing, you agree that your contributions are licensed under the Boost Software License 1.0.
