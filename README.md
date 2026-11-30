# uidai-analytics-engine

[![CI](https://github.com/sreecharan-desu/uidai-analytics-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/sreecharan-desu/uidai-analytics-engine/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Monthly ETL for the UIDAI Data Hackathon 2026: cleans Aadhaar enrolment and update data and serves it to Power BI.

**Live:** [uidai.sreecharandesu.in](https://uidai.sreecharandesu.in)

![Dashboard](public/og-image.png)

## Run locally

```bash
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload   # http://localhost:8000/dashboard
```

Or with Docker: `docker-compose up --build`.

ETL scripts need `DATA_GOV_API_KEY` and `GH_PAT` from `.env.example`.

## Stack

Python 3.11 · FastAPI · pandas · GitHub Actions · Cloudflare R2 · Power BI · Docker · Vercel

## Tests

```bash
pip install -r requirements.txt pandas numpy pytest
pytest -q
```

Fixture CSVs live in `tests/fixtures/`. CI runs these on every push and PR. The monthly clean workflow also fails if processed outputs are empty or missing required columns.

## License

MIT — see [LICENSE](LICENSE).
