# uidai-analytics-engine

[![CI](https://github.com/sreecharan-desu/uidai-analytics-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/sreecharan-desu/uidai-analytics-engine/actions/workflows/ci.yml)
[![License: BSL-1.0](https://img.shields.io/badge/License-BSL--1.0-blue.svg)](LICENSE)

A monthly ETL and small FastAPI service built for the UIDAI Data Hackathon 2026. It pulls the public Aadhaar enrolment, demographic-update and biometric-update datasets from data.gov.in, cleans and normalises state and district names, merges them into one master table, and publishes CSVs that Power BI reads.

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

Two GitHub Actions workflows run this on a schedule: `monthly-raw-download.yml` and `monthly-clean-processing.yml` (triggered after the first, or manually).

The FastAPI app in `app/` serves the dashboard page and streams CSV files from private GitHub release assets. Protected routes require an `x-api-key` header matching `CLIENT_API_KEY`. Query-string API keys are rejected.

## Local setup

Requires Python 3.11+.

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env     # fill in the values you need
uvicorn app.main:app --reload   # http://localhost:8000/dashboard
```

Docker: `docker-compose up --build`.

Environment variables (see `.env.example`): `DATA_GOV_API_KEY` for the download script, `GH_PAT` for release upload/download through the `gh` CLI, `CLIENT_API_KEY` and the Upstash Redis pair for the API.

## Running the ETL

```bash
python scripts/download_raw_from_github.py   # needs gh CLI and GH_TOKEN
python scripts/process_data.py               # reads public/datasets/*.csv
python scripts/check_data_quality.py
```

`process_data.py` expects `biometric.csv`, `enrollment.csv` (or `enrolment.csv`) and `demographic.csv` in `public/datasets/`. Outputs go to `public/master_dataset_final.csv` and `public/datasets/*_full.csv`. Large CSVs are git-ignored and distributed through releases.

## Tests and lint

```bash
ruff check .
pytest -q
```

Tests use the tiny CSVs in `tests/fixtures/` or generate files in a temp directory. They need no network, database or credentials. They cover the cleaning and normalisation helpers, the merge step, the data-quality gate, the release retry helper and API-key validation. CI runs both commands on every push to `main` and on pull requests.

## Power BI notes

- Load `master_dataset_final.csv` for cross-dataset views; use `source_dataset` (Biometric, Enrollment, Demographic) to slice, and `total_activity` as the combined measure.
- Use the `*_full.csv` files when you need only one source and its age-band columns.
- Join or filter on the cleaned `state` and `district` columns. Districts that could not be matched to the valid list and could not be recovered from pincode are labelled `Unknown`.
- Shared district names such as Bilaspur keep the original valid state. The pipeline does not reassign those rows by majority vote.

## Stack

Python, FastAPI, pandas, GitHub Actions and Releases, Power BI, Docker, Vercel.

## License

Boost Software License 1.0. See [LICENSE](LICENSE).
