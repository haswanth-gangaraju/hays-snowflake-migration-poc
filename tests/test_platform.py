import pytest

from ccs_platform.pipeline import (
    build_dashboard_release_check,
    build_event_stream_plan,
    build_lakehouse_serving_plan,
    build_pii_access_policy,
    summarize_platform_health,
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
            "feed_name": "infrastructure_events",
            "data_domain": "insurance_ops",
            "source_path": "abfss://landing/events/2026-03-19.parquet",
            "contains_sensitive_data": True,
            "owner_team": "platform-data",
        }
    )

    assert contract["catalog_name"] == "insurance_ops_infrastructure_events"
    assert contract["target_layers"] == ["bronze", "silver", "gold"]


def test_build_lakehouse_serving_plan_creates_databricks_to_dashboard_flow() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "infrastructure_events",
            "data_domain": "insurance_ops",
            "source_path": "abfss://landing/events/2026-03-19.parquet",
            "contains_sensitive_data": False,
            "owner_team": "platform-data",
        }
    )

    plan = build_lakehouse_serving_plan(contract)

    assert [step["name"] for step in plan] == [
        "bronze-ingest",
        "silver-curate",
        "gold-serve",
    ]
    assert plan[0]["engine"] == "azure_data_factory"
    assert plan[1]["engine"] == "azure_databricks"
    assert plan[2]["dataset"] == "gold_infrastructure_events"


def test_build_pii_access_policy_restricts_sensitive_feeds() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "customer_activity",
            "data_domain": "insurance_ops",
            "source_path": "abfss://landing/customer/2026-03-19.parquet",
            "contains_sensitive_data": True,
            "owner_team": "platform-data",
        }
    )

    policy = build_pii_access_policy(contract, consumers=["power_bi", "ops"])
    assert policy["classification"] == "restricted_pii"
    assert policy["consumers"] == ["power_bi", "ops"]


def test_build_event_stream_plan_adds_event_hub_steps() -> None:
    contract = validate_feed_contract(
        {
            "feed_name": "infrastructure_events",
            "data_domain": "insurance_ops",
            "source_path": "abfss://landing/events/2026-03-19.parquet",
            "contains_sensitive_data": False,
            "owner_team": "platform-data",
        }
    )

    plan = build_event_stream_plan(contract, broker="event_hub", dashboard="power_bi")
    assert [step["name"] for step in plan] == ["capture-stream", "curate-stream", "publish-dashboard"]
    assert plan[0]["broker"] == "event_hub"
    assert plan[2]["dashboard"] == "power_bi"


def test_summarize_platform_health_reports_stream_readiness() -> None:
    summary = summarize_platform_health(events_processed=1200, lag_seconds=8, failed_checks=0)
    assert summary == {"status": "pass", "events_processed": 1200, "lag_seconds": 8, "failed_checks": 0}


def test_build_dashboard_release_check_fails_when_controls_are_incomplete() -> None:
    summary = build_dashboard_release_check(tests_passed=7, tests_total=8, access_policy_ready=False, documentation_ready=True, dashboard_validated=False)

    assert summary["status"] == "fail"
    assert "access policy incomplete" in summary["reasons"]
    assert "dashboard validation incomplete" in summary["reasons"]


def test_build_dashboard_release_check_passes_when_all_controls_are_met() -> None:
    summary = build_dashboard_release_check(tests_passed=8, tests_total=8, access_policy_ready=True, documentation_ready=True, dashboard_validated=True)

    assert summary == {"status": "pass", "reasons": []}
