# SafePlan Manassas Traffic Archiver

15-minute traffic data archiver for City of Manassas corridors. GitHub Actions runs `.github/workflows/manassas_traffic_archiver.yml` on a 15-minute schedule.

## Required GitHub Actions secrets

Add these in **Settings → Secrets and variables → Actions**:

| Secret | Purpose |
| --- | --- |
| `TOMTOM_API_KEY` | TomTom Flow Segment Data API key |
| `SMARTERROADS_TOKEN` | Fallback VDOT SmarterRoads token used when a feed-specific token is not set |
| `SMARTERROADS_TOKENS_JSON` | JSON object of distinct per-dataset SmarterRoads tokens |

`SMARTERROADS_TOKENS_JSON` maps these feed keys to each dataset's `$2b$10$...` token:

```json
{
  "road_closures": "$2b$10$...",
  "work_zones": "$2b$10$...",
  "incidents": "$2b$10$...",
  "planned_events": "$2b$10$...",
  "traffic_sensors": "$2b$10$..."
}
```

Optional per-feed environment variables (`SMARTERROADS_TOKEN_ROAD_CLOSURES`, `SMARTERROADS_TOKEN_WORK_ZONES`, `SMARTERROADS_TOKEN_INCIDENTS`, `SMARTERROADS_TOKEN_PLANNED_EVENTS`, `SMARTERROADS_TOKEN_TRAFFIC_SENSORS`) override the JSON mapping for a single feed.

Optional: `DATABASE_URL` (Postgres/Supabase). If omitted, the workflow stores SQLite under `traffic_archive/` and commits it back to the repo.

## Manual test run

1. Open the repository on GitHub.
2. Go to **Actions**.
3. Select **SafePlan Manassas 15-Min Traffic Archiver**.
4. Click **Run workflow** (`workflow_dispatch`), then **Run workflow** again to confirm.

The scheduled job also runs every 15 minutes UTC (`:00`, `:15`, `:30`, `:45`).
