# Market search

A Swedish, Docker-ready multi-market listing watcher. The app supports saved searches, multi-select criteria, market/platform selection, SEK display, result cards, and an in-app simulated notification record.

## Run

1. Copy `.env.example` to `.env` and add a Tradera developer App ID and App Key from https://api.tradera.com/register.
2. Run `docker compose up --build -d`.
3. Open http://localhost:8000.

The ⚙ settings panel has General and API Keys sections. Theme and default refresh interval are saved in SQLite. API keys are encrypted with Fernet before being stored; set `APP_ENCRYPTION_KEY` in `.env` if you want to manage the encryption key yourself. Otherwise, the app generates and persists one in the Docker data volume. Tradera credentials saved in the panel override environment credentials; when absent, the app falls back to `TRADERA_APP_ID` and `TRADERA_APP_KEY`.

Tradera uses its official REST API v4 search endpoints. Other sources are shown in the UI but do not yet have connectors in this first build. Do not treat them as live until an API/feed is configured and verified. Vinted has no documented public catalog API; its Pro API is restricted to allowlisted businesses and seller inventory workflows. This project does not bypass login, CAPTCHAs, or platform access controls.

## Current limitations

- Tradera credentials are required for live results. Prices are displayed in SEK; non-SEK listing prices are not currency-converted in this first build.
- Source-specific Vinted taxonomies, per-platform unsupported-filter controls, special category editors, and additional marketplace connectors remain to be added.
- The one-minute refresh interval is the default. A lower bound is enforced to avoid excessive polling.
- Notification events are stored as simulated in-app records; no email, push, or messaging service is configured.
- Listings whose sale state cannot be confirmed are marked “Status okänd”. Confirmed sold listings are excluded from results.
