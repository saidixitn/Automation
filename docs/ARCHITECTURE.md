# Architecture Overview: Automation

## Overview

`Automation` runs scheduled Python telemetry syncs and automated email reporting pipelines without persisting local state.

## Data Flow

```
MongoDB (`google_creds.creds` + `mongo_creds.creds` + domain stats)
   |
   +---> banana.py -----------------> Google Sheets (per-date incremental upsert)
   |
   +---> clicks_email_report.py ----> Gmail SMTP (daily HTML performance digest)
```

## Components

- `banana.py`: Loads domain mappings and service account credentials from MongoDB, aggregates date-scoped metrics with Pandas, and updates Google Sheets idempotently (`smart_update`).
- `clicks_email_report.py`: Queries domain statistics for `YYYY-MM-DD`, joins configuration from Google Sheets (`Domain Stats`), and sends formatted HTML reports via SSL SMTP (`465`).
- `test.py`: One-time utility to upload a local service account JSON into `google_creds.creds` using `REMOTE_MONGO_URI`.
- `examples/workflows/`: Reference GitHub Actions cron templates (`daily-report.yml` and `email_report.yml`) designed for repository secrets.
