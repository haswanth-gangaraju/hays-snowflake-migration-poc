def validate_feed_contract(payload: dict) -> dict:
    required = [
        "feed_name",
        "data_domain",
        "source_path",
        "contains_sensitive_data",
        "owner_team",
    ]
    missing = [field for field in required if field not in payload]
    if missing:
        raise ValueError(f"missing required fields: {', '.join(missing)}")

    feed_name = str(payload["feed_name"])
    return {
        "feed_name": feed_name,
        "data_domain": str(payload["data_domain"]),
        "source_path": str(payload["source_path"]),
        "contains_sensitive_data": bool(payload["contains_sensitive_data"]),
        "owner_team": str(payload["owner_team"]),
        "catalog_name": f"{payload['data_domain']}_{feed_name}",
        "target_layers": ["bronze", "silver", "gold"],
    }


def build_medallion_plan(contract: dict) -> list[dict]:
    access_policy = "pseudonymised_gold" if contract["contains_sensitive_data"] else "standard_gold"
    feed_name = contract["feed_name"]
    return [
        {
            "name": "bronze-ingest",
            "engine": "azure_synapse_pipeline",
            "source_path": contract["source_path"],
        },
        {
            "name": "silver-standardise",
            "engine": "pyspark",
            "depends_on": ["bronze-ingest"],
        },
        {
            "name": "gold-publish",
            "dataset": f"gold_{feed_name}",
            "access_policy": access_policy,
            "depends_on": ["silver-standardise"],
        },
    ]


def build_purview_record(contract: dict) -> dict:
    classification = "nhs_sensitive" if contract["contains_sensitive_data"] else "internal_standard"
    feed_name = contract["feed_name"]
    return {
        "asset_name": contract["catalog_name"],
        "owner_team": contract["owner_team"],
        "lineage": [f"bronze_{feed_name}", f"silver_{feed_name}", f"gold_{feed_name}"],
        "classification": classification,
    }


def build_lakehouse_serving_plan(contract: dict) -> list[dict]:
    feed_name = contract["feed_name"]
    return [
        {"name": "bronze-ingest", "engine": "azure_data_factory", "source_path": contract["source_path"]},
        {"name": "silver-curate", "engine": "azure_databricks", "depends_on": ["bronze-ingest"]},
        {
            "name": "gold-serve",
            "dataset": f"gold_{feed_name}",
            "access_policy": "restricted_gold" if contract["contains_sensitive_data"] else "standard_gold",
            "depends_on": ["silver-curate"],
        },
    ]


def build_pii_access_policy(contract: dict, *, consumers: list[str]) -> dict:
    return {
        "dataset": contract["catalog_name"],
        "classification": "restricted_pii" if contract["contains_sensitive_data"] else "internal_standard",
        "consumers": consumers,
    }


def build_event_stream_plan(contract: dict, *, broker: str, dashboard: str) -> list[dict]:
    return [
        {"name": "capture-stream", "broker": broker, "source_path": contract["source_path"]},
        {"name": "curate-stream", "engine": "azure_databricks", "depends_on": ["capture-stream"]},
        {"name": "publish-dashboard", "dashboard": dashboard, "depends_on": ["curate-stream"]},
    ]


def summarize_platform_health(*, events_processed: int, lag_seconds: int, failed_checks: int) -> dict:
    return {
        "status": "pass" if lag_seconds <= 30 and failed_checks == 0 else "fail",
        "events_processed": events_processed,
        "lag_seconds": lag_seconds,
        "failed_checks": failed_checks,
    }


def build_dashboard_release_check(
    *,
    tests_passed: int,
    tests_total: int,
    access_policy_ready: bool,
    documentation_ready: bool,
    dashboard_validated: bool,
) -> dict:
    reasons: list[str] = []
    if tests_passed != tests_total:
        reasons.append("test suite incomplete")
    if not access_policy_ready:
        reasons.append("access policy incomplete")
    if not documentation_ready:
        reasons.append("documentation incomplete")
    if not dashboard_validated:
        reasons.append("dashboard validation incomplete")
    return {"status": "pass" if not reasons else "fail", "reasons": reasons}
