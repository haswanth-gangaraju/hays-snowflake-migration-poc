import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent / "src"))
from ccs_platform.pipeline import validate_feed_contract, build_medallion_plan, build_purview_record, summarize_release_readiness

try:
    validate_feed_contract({"feed_name":"referrals","source_path":"abfss://landing/referrals/2026-03-12.parquet","contains_sensitive_data":True,"owner_team":"analytics-platform"})
    raise AssertionError("Expected ValueError for missing data_domain")
except ValueError as exc:
    assert str(exc) == "missing required fields: data_domain"

contract_sensitive = validate_feed_contract({"feed_name":"referrals","data_domain":"community_care","source_path":"abfss://landing/referrals/2026-03-12.parquet","contains_sensitive_data":True,"owner_team":"analytics-platform"})
assert contract_sensitive["catalog_name"] == "community_care_referrals"
assert contract_sensitive["target_layers"] == ["bronze", "silver", "gold"]

contract_standard = validate_feed_contract({"feed_name":"caseload","data_domain":"operations","source_path":"abfss://landing/caseload/2026-03-12.parquet","contains_sensitive_data":False,"owner_team":"analytics-platform"})
plan = build_medallion_plan(contract_standard)
assert [step["name"] for step in plan] == ["bronze-ingest", "silver-standardise", "gold-publish"]
assert plan[0]["engine"] == "azure_synapse_pipeline"
assert plan[1]["engine"] == "pyspark"
assert plan[2]["dataset"] == "gold_caseload"
assert plan[2]["access_policy"] == "standard_gold"

pii_plan = build_medallion_plan(contract_sensitive)
assert pii_plan[-1]["access_policy"] == "pseudonymised_gold"

record_sensitive = build_purview_record(contract_sensitive)
assert record_sensitive == {"asset_name":"community_care_referrals","owner_team":"analytics-platform","lineage":["bronze_referrals","silver_referrals","gold_referrals"],"classification":"nhs_sensitive"}
record_standard = build_purview_record(contract_standard)
assert record_standard["classification"] == "internal_standard"

summary_fail = summarize_release_readiness(tests_passed=7, tests_total=8, purview_registered=False, documentation_ready=False, peer_review_complete=False)
assert summary_fail["status"] == "fail"
assert "test suite incomplete" in summary_fail["reasons"]
assert "purview registration incomplete" in summary_fail["reasons"]
assert "documentation incomplete" in summary_fail["reasons"]
assert "peer review incomplete" in summary_fail["reasons"]

summary_ok = summarize_release_readiness(tests_passed=8, tests_total=8, purview_registered=True, documentation_ready=True, peer_review_complete=True)
assert summary_ok == {"status":"pass","reasons":[]}

print("verification passed")
