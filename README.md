# Hays Snowflake Migration POC

Focused proof of concept for a Hays contract-style Snowflake migration and governed analytics delivery workflow in a BFSI environment.

## What it demonstrates

- Feed-contract validation for migration-ready BFSI dataset ingestion
- Modern serving-plan generation across staged analytical layers
- Governed publication planning for regulated reporting outputs
- PII-aware access policy generation for sensitive financial datasets
- Release checks for dependable post-migration analytics publication

## Run checks

```powershell
$env:PYTHONPATH='src'
python -m pytest -q
```
