# IO Associates Insurance Databricks Platform POC

Focused proof of concept for an IO Associates contract-style Azure Databricks platform supporting insurance operations and regulated analytics.

## What it demonstrates

- Feed-contract validation for Azure-first insurance event ingestion
- Lakehouse serving-plan generation across bronze, silver, and gold layers
- Event-stream planning for Event Hub / Kafka-style capture into Databricks
- PII-aware access policy generation for regulated datasets
- Dashboard release checks for downstream analytical publication

## Run checks

```powershell
$env:PYTHONPATH='src'
python -m pytest -q
```
