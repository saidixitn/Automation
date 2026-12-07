# Automation

Automated Python reporting and Google Sheets synchronization pipelines designed to run on a schedule via GitHub Actions or local cron.

---

## What It Is

`Automation` collects daily click and campaign performance metrics from MongoDB databases, aggregates the numbers with Pandas, writes structured updates into Google Sheets, and dispatches daily HTML performance summaries by email.

---

## Why It Was Built

Manual spreadsheet exports and ad-hoc database queries are error-prone and slow down daily reporting. This repository automates the full loop:

1. **Centralized Credentials Lookup:** Service account JSON is stored securely in MongoDB (`google_creds.creds`) or passed via environment variables so runners stay stateless.
2. **Idempotent Sheet Updates:** `banana.py` safely replaces rows for matching dates rather than duplicating records when re-run.
3. **Automated Email Digests:** `clicks_email_report.py` formats daily statistics into readable HTML summaries and sends them via SMTP.

---

## How It Works

```
[ MongoDB Clusters ] ---> [ banana.py ] -------------> [ Google Sheets ]
        |
        +---------------> [ clicks_email_report.py ] --> [ SMTP Email Digests ]
```

- `banana.py`: Connects to `REMOTE_MONGO_URI`, fetches domain mappings from `mongo_creds.creds`, aggregates metrics for a target date, and updates worksheets in Google Sheets.
- `clicks_email_report.py`: Queries domain statistics for a given `YYYY-MM-DD` date, enriches metrics from Google Sheets, and dispatches HTML digest emails.
- `test.py`: Helper utility to seed Google service account JSON into the `google_creds.creds` MongoDB collection.

---

## Quickstart

### 1. Install Dependencies

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
cp .env.example .env
```

Set `REMOTE_MONGO_URI` and `SMTP_PASS` in `.env` (or as GitHub Repository Secrets if running via GitHub Actions).

### 3. Run Reports

```bash
# Sync daily metrics to Google Sheets
python3 banana.py 2026-01-15

# Send daily HTML email digest
python3 clicks_email_report.py 2026-01-15
```

---

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
