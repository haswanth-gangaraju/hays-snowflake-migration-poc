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


def build_geospatial_processing_plan(
    contract: dict,
    *,
    geometry_format: str,
    reference_system: str,
    public_datasets: list[str],
) -> list[dict]:
    feed_name = contract["feed_name"]
    return [
        {
            "name": "load-boundaries",
            "geometry_format": geometry_format,
            "source_path": contract["source_path"],
        },
        {
            "name": "normalise-geometry",
            "engine": "python-geospatial",
            "reference_system": reference_system,
            "depends_on": ["load-boundaries"],
        },
        {
            "name": "spatial-enrichment",
            "engine": "spark-or-adf",
            "public_datasets": public_datasets,
            "depends_on": ["normalise-geometry"],
        },
        {
            "name": "publish-national-insight",
            "dataset": f"national_{feed_name}",
            "depends_on": ["spatial-enrichment"],
        },
    ]


def summarize_national_insight(
    *,
    regional_counts: dict[str, int],
    national_total: int,
    data_quality_score: float,
) -> dict:
    status = "pass" if national_total >= sum(regional_counts.values()) and data_quality_score >= 0.95 else "fail"
    return {
        "status": status,
        "regional_coverage": len(regional_counts),
        "national_total": national_total,
        "data_quality_score": data_quality_score,
    }


def summarize_release_readiness(
    *,
    tests_passed: int,
    tests_total: int,
    purview_registered: bool,
    documentation_ready: bool,
    peer_review_complete: bool,
) -> dict:
    reasons: list[str] = []
    if tests_passed != tests_total:
        reasons.append("test suite incomplete")
    if not purview_registered:
        reasons.append("purview registration incomplete")
    if not documentation_ready:
        reasons.append("documentation incomplete")
    if not peer_review_complete:
        reasons.append("peer review incomplete")
    return {"status": "pass" if not reasons else "fail", "reasons": reasons}
