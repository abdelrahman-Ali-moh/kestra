# Odoo → CSV ETL Pipeline (Kestra)

A medallion-architecture (Bronze / Silver / Gold) ETL pipeline that extracts
project data from Odoo ERP and produces clean, company-split CSV files ready
for Power BI, running on a scheduled basis via **[Kestra](https://kestra.io)**.

Built for **Hadi Bin Shujaa for Contracting** and its sister entity **Al Raya**.

## Architecture

```
Odoo ERP  →  Bronze (raw JSON)  →  Silver (cleaned/typed CSV)  →  Gold (split by company)  →  Local folder → Power BI
```

| Layer      | What it does                                                         |
|------------|-----------------------------------------------------------------------|
| **Bronze** | Pulls raw records from Odoo's `project.task` and `project.achievement` models via JSON-RPC, saved as-is (no transformation) |
| **Silver** | Flattens nested Odoo fields, applies correct data types (dates, booleans, numerics), drops empty/complex columns |
| **Gold**   | Splits cleaned data by company (`bin_shujaa` / `al_raya`) and year into final business-ready CSVs |
| **Publish**| Copies Gold CSVs to a local folder Power BI reads via *Get Data → Folder* |

## Orchestration

The pipeline runs as a [Kestra](https://kestra.io) flow (`odoo_project_pipeline.yaml`),
with each layer as a separate task and a **Schedule trigger running every 6 hours** —
replacing the previous Windows Task Scheduler + `.bat` file setup.

Kestra runs each Python task in its own Docker container, passing files between
Bronze → Silver → Gold automatically, and gives full execution history, logs,
and per-task outputs in its web UI.

## Files

- `odoo_project_pipeline.yaml` — the Kestra flow definition (Bronze/Silver/Gold + schedule)
- `odoo_csv_pipeline.py` — standalone Python script version of the pipeline (pre-Kestra, kept for reference / manual runs)

## Setup

1. Run Kestra locally via Docker:
   ```bash
   docker run --pull=always --rm -it -p 8080:8080 --user=root \
     -v /var/run/docker.sock:/var/run/docker.sock \
     -v /tmp:/tmp \
     -v C:/KestraOutput:/kestra_output \
     kestra/kestra:latest server local
   ```
2. Open the Kestra UI at `http://localhost:8080` and create an admin account.
3. In the `bin_shujaa` namespace's **KV Store**, add:
   - `ODOO_USERNAME`
   - `ODOO_PASSWORD`
4. Create a new flow and paste in the contents of `odoo_project_pipeline.yaml`.
5. Run it manually once to verify, then let the 6-hour schedule take over.
6. Point Power BI Desktop at `C:\KestraOutput\gold` via *Get Data → Folder*.

## Notes

- Credentials are never stored in the flow file — they're read from Kestra's KV Store at runtime.
- `odoo_csv_pipeline.py` reads `ODOO_PASSWORD` from an environment variable, not hardcoded.
