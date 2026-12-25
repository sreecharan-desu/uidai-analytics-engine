# Civicflow

This is a college project: the UIDAI hackathon 2026 data pipeline and dashboard.

[![CI](https://github.com/sreecharan-desu/civicflow/actions/workflows/ci.yml/badge.svg)](https://github.com/sreecharan-desu/civicflow/actions/workflows/ci.yml)
[![License: BSL-1.0](https://img.shields.io/badge/License-BSL--1.0-blue.svg)](LICENSE)

Civicflow is a monthly ETL and small FastAPI service built for the UIDAI Data Hackathon 2026. It pulls the public Aadhaar enrolment, demographic-update and biometric-update datasets from data.gov.in, cleans and normalises state and district names, merges them into one master table, and publishes CSVs that Power BI reads.

Live dashboard: [uidai.sreecharandesu.in](https://uidai.sreecharandesu.in)

![Dashboard](public/og-image.png)

## Data flow

```
data.gov.in API
   |  scripts/download_full_data.py   (paged download, retries, uploads raw CSVs)
   v
GitHub Release  dataset-raw          (storage repo, raw CSVs)
   |  scripts/download_raw_from_github.py
   v
scripts/process_data.py
   - parse dates, compute per-dataset totals
   - normalise state / district spellings (aliases scoped by state)
   - keep a valid original state; do not guess a state for a shared district name
   - recover a missing location from a pincode only when that pin maps to one place
   - quarantine rows whose state is still invalid and write reconcilable counts
   - write master_dataset_final.csv and *_full.csv per source
   v
scripts/check_data_quality.py        (fails on missing/empty outputs, columns, dates, or row-count loss)
   |  scripts/upload_to_github.py
   v
GitHub Release  dataset-latest  ->  Power BI / API
```

Two GitHub Actions workflows run the production pipeline on a schedule: `monthly-raw-download.yml` and `monthly-clean-processing.yml`. Those jobs need maintainer secrets. Contributor setup does not run them.

The FastAPI app in `app/` serves the dashboard page and, when configured, streams CSV files from private GitHub release assets. Protected routes require an `x-api-key` header matching `CLIENT_API_KEY`. Query-string API keys are rejected.

The dashboard HTML is served from the same origin as the API. It embeds a public Power BI report and does not call the CSV API from the browser. CORS therefore allows only the documented local hosts and the live site:

- `http://localhost:8000`
- `http://127.0.0.1:8000`
- `https://uidai.sreecharandesu.in`

Credentialed wildcard CORS is not enabled. Override the list with `CORS_ORIGINS` if you host the page on another origin. A `*` entry is ignored.

## Local setup

Requires Python 3.11+. No production secrets are required to open the dashboard, lint, or run tests.

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

Then open:

- [http://127.0.0.1:8000/dashboard](http://127.0.0.1:8000/dashboard)
- [http://127.0.0.1:8000/dashboard/](http://127.0.0.1:8000/dashboard/)

Docker:

```bash
cp .env.example .env    # leave the secret fields blank
docker-compose up --build
```

`.env.example` lists optional production variables: `DATA_GOV_API_KEY` for the maintainer download script, `GH_PAT` for private release assets, `CLIENT_API_KEY` for protected CSV routes, and the Upstash Redis pair. Leave them unset for local dashboard work.

## Local pipeline with fixtures

The committed files in `tests/fixtures/` are synthetic. Use them to exercise cleaning without calling data.gov.in and without writing the `dataset-raw` or `dataset-latest` releases:

```bash
mkdir -p public/datasets
cp tests/fixtures/biometric.csv tests/fixtures/enrollment.csv tests/fixtures/demographic.csv public/datasets/
python scripts/process_data.py
python scripts/check_data_quality.py
```

Outputs go to git-ignored files under `public/`. `process_data.py` expects `biometric.csv`, `enrollment.csv` (or `enrolment.csv`) and `demographic.csv` in `public/datasets/`.

## Maintainer ETL

These commands need network access and maintainer credentials. They are not part of contributor setup, CI for pull requests, or the local dashboard.

```bash
python scripts/download_raw_from_github.py   # needs gh CLI and GH_TOKEN
python scripts/process_data.py               # reads public/datasets/*.csv
python scripts/check_data_quality.py
```

Large CSVs are git-ignored and distributed through releases.

## Tests and lint

```bash
ruff check .
pytest -q
```

Tests use the tiny CSVs in `tests/fixtures/` or generate files in a temp directory. They need no network, database or credentials. They cover the cleaning and normalisation helpers, the merge step, the data-quality gate, the release retry helper, API-key validation, `/dashboard` and `/dashboard/`, and the CORS allow-list. CI runs both commands on every push to `main` and on pull requests.

## Power BI notes

- Load `master_dataset_final.csv` for cross-dataset views; use `source_dataset` (Biometric, Enrollment, Demographic) to slice, and `total_activity` as the combined measure.
- Use the `*_full.csv` files when you need only one source and its age-band columns.
- Join or filter on the cleaned `state` and `district` columns. Districts that could not be matched to the valid list and could not be recovered from pincode are labelled `Unknown`.
- Shared district names such as Bilaspur keep the original valid state. The pipeline does not reassign those rows by majority vote.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), and [CHANGELOG.md](CHANGELOG.md).

## Stack

Python, FastAPI, pandas, GitHub Actions and Releases, Power BI, Docker, Vercel.

## License

Boost Software License 1.0. See [LICENSE](LICENSE).
