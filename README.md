# Civicflow

Civicflow cleans public Aadhaar enrolment and update CSVs into one master table, and serves a local dashboard. This is a college project.

Live dashboard: [uidai.sreecharandesu.in](https://uidai.sreecharandesu.in)

## Run

Needs Python 3.11 or newer. The dashboard, lint, and tests do not need secrets.

```bash
git clone https://github.com/sreecharan-desu/civicflow.git
cd civicflow
python -m venv venv && source venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

Open [http://127.0.0.1:8000/dashboard](http://127.0.0.1:8000/dashboard).

To clean the synthetic fixtures:

```bash
mkdir -p public/datasets
cp tests/fixtures/biometric.csv tests/fixtures/enrollment.csv tests/fixtures/demographic.csv public/datasets/
python scripts/process_data.py
python scripts/check_data_quality.py
```

Outputs go under `public/`. Do not use this local path to write the `dataset-raw` or `dataset-latest` releases.

## Layout

```
app/        dashboard and API
scripts/    download, clean, and quality checks
tests/      fixtures and tests
public/     dashboard assets
api/        hosted entry point
```

## Test

```bash
ruff check .
pytest -q
```

## License

[BSL-1.0](LICENSE)
