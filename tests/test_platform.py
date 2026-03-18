import pytest

from ccs_platform.pipeline import (
    build_medallion_plan,
    build_geospatial_processing_plan,
    build_purview_record,
    summarize_national_insight,
    summarize_release_readiness,
    validate_feed_contract,
)


def test_validate_feed_contract_rejects_missing_required_fields() -> None:
    with pytest.raises(ValueError, match="missing required fields: data_domain"):
        validate_feed_contract(
            {
                "feed_name": "referrals",
                "source_path": "abfss://landing/referrals/2026-03-12.parquet",
                "contains_sensitive_data": True,
                "owner_team": "analytics-platform",
            }
        )


def test_validate_feed_contract_normalizes_domain_and_catalogue_names() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "referrals",
            "data_domain": "community_care",
            "source_path": "abfss://landing/referrals/2026-03-12.parquet",
            "contains_sensitive_data": True,
            "owner_team": "analytics-platform",
        }
    )

    assert contract["catalog_name"] == "community_care_referrals"
    assert contract["target_layers"] == ["bronze", "silver", "gold"]


def test_build_medallion_plan_creates_synapse_to_gold_flow() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "referrals",
            "data_domain": "community_care",
            "source_path": "abfss://landing/referrals/2026-03-12.parquet",
            "contains_sensitive_data": False,
            "owner_team": "analytics-platform",
        }
    )

    plan = build_medallion_plan(contract)

    assert [step["name"] for step in plan] == [
        "bronze-ingest",
        "silver-standardise",
        "gold-publish",
    ]
    assert plan[0]["engine"] == "azure_synapse_pipeline"
    assert plan[1]["engine"] == "pyspark"
    assert plan[2]["dataset"] == "gold_referrals"


def test_build_medallion_plan_masks_sensitive_feeds_before_gold_publish() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "referrals",
            "data_domain": "community_care",
            "source_path": "abfss://landing/referrals/2026-03-12.parquet",
            "contains_sensitive_data": True,
            "owner_team": "analytics-platform",
        }
    )

    plan = build_medallion_plan(contract)

    assert plan[-1]["access_policy"] == "pseudonymised_gold"


def test_build_purview_record_captures_lineage_and_owner() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "referrals",
            "data_domain": "community_care",
            "source_path": "abfss://landing/referrals/2026-03-12.parquet",
            "contains_sensitive_data": True,
            "owner_team": "analytics-platform",
        }
    )

    record = build_purview_record(contract)

    assert record == {
        "asset_name": "community_care_referrals",
        "owner_team": "analytics-platform",
        "lineage": ["bronze_referrals", "silver_referrals", "gold_referrals"],
        "classification": "nhs_sensitive",
    }


def test_build_geospatial_processing_plan_adds_geojson_and_ons_steps() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "screening_sites",
            "data_domain": "screening",
            "source_path": "abfss://landing/sites/2026-03-18.parquet",
            "contains_sensitive_data": False,
            "owner_team": "geo-analytics",
        }
    )

    plan = build_geospatial_processing_plan(
        contract,
        geometry_format="geojson",
        reference_system="EPSG:27700",
        public_datasets=["ons_boundaries", "imd_lookups"],
    )

    assert [step["name"] for step in plan] == [
        "load-boundaries",
        "normalise-geometry",
        "spatial-enrichment",
        "publish-national-insight",
    ]
    assert plan[1]["reference_system"] == "EPSG:27700"
    assert plan[2]["public_datasets"] == ["ons_boundaries", "imd_lookups"]


def test_summarize_national_insight_reports_local_and_national_coverage() -> None:
    summary = summarize_national_insight(
        regional_counts={"north_west": 12, "midlands": 9},
        national_total=21,
        data_quality_score=0.98,
    )

    assert summary["status"] == "pass"
    assert summary["regional_coverage"] == 2
    assert summary["national_total"] == 21
    assert summary["data_quality_score"] == 0.98


def test_summarize_release_readiness_fails_when_controls_are_incomplete() -> None:
    summary = summarize_release_readiness(
        tests_passed=7,
        tests_total=8,
        purview_registered=False,
        documentation_ready=True,
        peer_review_complete=False,
    )

    assert summary["status"] == "fail"
    assert "purview registration incomplete" in summary["reasons"]
    assert "peer review incomplete" in summary["reasons"]


def test_summarize_release_readiness_passes_when_all_controls_are_met() -> None:
    summary = summarize_release_readiness(
        tests_passed=8,
        tests_total=8,
        purview_registered=True,
        documentation_ready=True,
        peer_review_complete=True,
    )

    assert summary == {"status": "pass", "reasons": []}
