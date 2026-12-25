# Security Policy

## Supported versions

| Version | Supported |
| ------- | --------- |
| `main`  | Yes       |

This repository has no tagged release line yet. Security fixes land on `main`.

## Reporting a vulnerability

Please don't open a public issue for security problems. Report them privately with
[GitHub's private vulnerability reporting](https://github.com/sreecharan-desu/hack.civicflow/security/advisories/new).

Include the affected route or script, steps to reproduce, and the impact you see. You should get a reply within a week, and we'll keep you posted while a fix is prepared.

## Scope

Of particular interest:

- API-key checks on `/api/datasets/*` and `/api/integration/powerbi` (header `x-api-key` only; query-string keys must stay rejected)
- Path or filename handling when the API streams GitHub release assets
- Accidental exposure of `GH_PAT`, `CLIENT_API_KEY`, `DATA_GOV_API_KEY`, or Redis tokens
- CORS or browser access that would let an untrusted origin read authenticated responses

The public homepage, report, and notes are static HTML. The report embeds Power BI. Local clones and CI must not need production credentials. Do not include live keys in reports.
