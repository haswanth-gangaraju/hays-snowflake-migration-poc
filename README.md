# Sanderson NHS Geospatial Data POC

Focused proof of concept for a Sanderson NHS geospatial data-engineering contract workflow.

## What it demonstrates

- Feed-contract validation for governed NHS data ingestion
- Medallion-style pipeline planning across bronze, silver, and gold layers
- Geospatial processing planning for GeoJSON and ONS-enriched national insight datasets
- Purview catalogue record generation with lineage and ownership
- Release-readiness checks covering tests, documentation, catalogue registration, and peer review

## Run checks

```powershell
$env:PYTHONPATH='src'
python -m pytest -q
```
