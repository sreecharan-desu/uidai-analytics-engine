# Civicflow

Civicflow prepares public monthly Aadhaar enrolment and update extracts for district comparison. It publishes a Power BI report, keeps the cleaned tables private, and exposes a slim authenticated API.

This is an independent college project. It is not an official UIDAI service, and it does not handle personal Aadhaar records.

Live site: [https://uidai.sreecharandesu.in](https://uidai.sreecharandesu.in)

That custom domain is the public host for this app. It currently returns HTTP 500 (`FUNCTION_INVOCATION_FAILED`) and will keep doing so until this change is merged and Vercel redeploys production.

Project alias: [https://uidai-daily-data-sync-sreecharan-desus-projects.vercel.app](https://uidai-daily-data-sync-sreecharan-desus-projects.vercel.app)

Preview alias for this pull request: [https://uidai-daily-data-sync-git-curs-17b3a5-sreecharan-desus-projects.vercel.app](https://uidai-daily-data-sync-git-curs-17b3a5-sreecharan-desus-projects.vercel.app)

Unauthenticated requests to those Vercel aliases redirect to Vercel sign-in.

This public site does not use a database.

## Run locally

Needs Python 3.11 or newer. The public pages, lint, and tests do not need secrets.

```bash
git clone https://github.com/sreecharan-desu/hack.civicflow.git
cd hack.civicflow
python -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

Open [http://127.0.0.1:8000/](http://127.0.0.1:8000/), [http://127.0.0.1:8000/dashboard](http://127.0.0.1:8000/dashboard), or [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs).

To clean the synthetic fixtures:

```bash
mkdir -p public/datasets
cp tests/fixtures/biometric.csv tests/fixtures/enrollment.csv tests/fixtures/demographic.csv public/datasets/
python scripts/process_data.py
python scripts/check_data_quality.py
```

Outputs go under `public/`. Do not use this local path to write the `dataset-raw` or `dataset-latest` releases.

## Deploy

The Vercel project that serves this repository is `uidai-daily-data-sync`. Production is the custom domain above.

Vercel hosts the public site and the slim FastAPI process. The homepage, report, and notes are static files in `public/`. They stay available even when dataset credentials are absent. In that case the API starts in demo mode: `/api/health` returns `mode: demo`, and CSV routes stay closed.

### What deploys on Vercel

- `public/index.html`, `public/dashboard.html`, `public/docs.html`, and the supporting CSS, script, and images
- Python entry points `api/index.py`, root `main.py`, and `app.main:app`
- `/api/health` and the authenticated dataset routes

### What must stay off Vercel

- Monthly download and cleaning (`scripts/`, pandas, numpy)
- Raw and master CSVs
- GitHub Actions jobs that write `dataset-raw` and `dataset-latest`

Those jobs need a long-lived runner, a data.gov.in key, and write access to the private storage repository. A Vercel function is the wrong place for that work: the extracts are large, the jobs run for minutes, and the CSV payload does not belong in a serverless bundle.

This repository streams private GitHub release assets. The earlier architecture drawing that showed a Cloudflare R2 bucket and signed URLs is not implemented here.

### Environment variables

Set these in the Vercel project only when the matching feature is required. Do not commit a `.env` file.

| Name | Required for | Notes |
| --- | --- | --- |
| `CLIENT_API_KEY` | Authenticated CSV routes | Clients send this value in the `x-api-key` header. |
| `GH_PAT` | Streaming private release assets | Token with read access to `sreecharan-desu/uidai-data-storage`. `GH_TOKEN` is accepted as an alias. |
| `DATA_GOV_API_KEY` | GitHub Actions download job | Not used by the Vercel function. |
| `CORS_ORIGINS` | Extra browser origins | Comma-separated. `*` is ignored. |
| `KILL_SWITCH` | Emergency pause | Set to `true` to return HTTP 503. |
| `CRON_SECRET` | Optional | Not required for `/api/health`. |
| `UPSTASH_REDIS_REST_URL` / `UPSTASH_REDIS_REST_TOKEN` | Unused | Listed so an old project setting is not mistaken for a boot requirement. |

`NODE_ENV=production` is optional. Missing secrets do not crash process start.

Cloudflare R2 variables (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_BUCKET`) are not read by this codebase.

## Layout

```
app/        dashboard routes and slim API
scripts/    download, clean, and quality checks (off Vercel)
tests/      fixtures and tests
public/     homepage, report, notes, and static assets
api/        Vercel function entry point
main.py     alternate FastAPI entry point
```

## Test

```bash
ruff check .
pytest -q
```

## License

[BSL-1.0](LICENSE)
