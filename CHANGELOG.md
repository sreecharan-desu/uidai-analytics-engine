# Changelog

All notable changes to this project are documented here.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This repository does not publish version tags yet; unreleased notes collect changes on `main`.

## [Unreleased]

### Security
- Fixed an unauthenticated file read: a path such as `//etc/passwd` returned files from outside `public/`. The route now serves page assets inside `public/` only.
- Pipeline inputs and outputs moved from `public/` to `data/`, so local and container runs no longer publish them.

### Fixed
- The live homepage no longer depends on a Vercel function rewrite. Public pages are static files, and the FastAPI process starts without production secrets.
- The Vercel function config stays on `api/index.py`, which is the entry this project already builds.
- Runtime dependencies are declared in `pyproject.toml`, which is the file this Vercel project installs from.
- README clone instructions now point at `hack.civicflow`.
- `/dashboard/` now serves the same dashboard page as `/dashboard`.

### Added
- Deploy notes, a slim runtime requirement set, `/api/health`, and a demo mode for missing storage or client credentials.
- Homepage, notes page, and empty, loading, and error states for the Power BI report.
- CORS no longer allows every origin. Browser reads are limited to `http://localhost:8000`, `http://127.0.0.1:8000`, and `https://uidai.sreecharandesu.in`. Credentialed wildcard CORS stays off.
- `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, and this changelog.
- README instructions for a local dashboard and fixture-based pipeline run that need no production secrets and do not write GitHub release assets.

## [2026-12-24]

### Fixed
- Shared district names such as Bilaspur keep a valid original state. The pipeline does not reassign those rows by majority vote.
- Incomplete public-data downloads fail closed instead of publishing a short file.

## [2026-12-22]

### Fixed
- District aliases that split or dropped districts.
- Raw enrollment filename, API-key comparison, date parsing, and silent download failures.

## [2026-12-21]

### Changed
- ETL edge cases, lint, pipeline tests, and README rewrite.

## [2026-11-30]

### Added
- pytest coverage, CI, and monthly data-quality checks.
