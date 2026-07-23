"""NEGATIVE guardrail case, kept OUT of the main definitions on purpose: a job
whose automation condition is a bare asset-level eager() with no
any/all_job_root_assets_match wrapper. A code location loading this file must
FAIL to load with "Failed to resolve asset job bare_condition_demo_job",
caused by the wrap-with-job_root_assets_match error. If it loads cleanly, the
definition-time guardrail is broken.

Add it as its own code location (see locations.yaml) so the expected load
error doesn't take down the main da_scenarios location.
"""

import dagster as dg


@dg.asset(key_prefix=["bare_condition"], group_name="bare_condition")
def upstream() -> None: ...


@dg.asset(key_prefix=["bare_condition"], group_name="bare_condition", deps=[upstream])
def b() -> None: ...


demo_job = dg.define_asset_job(
    "bare_condition_demo_job",
    selection=[b],
    # deliberately NOT wrapped in all/any_job_root_assets_match
    automation_condition=dg.AutomationCondition.eager(),  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
)

defs = dg.Definitions(assets=[upstream, b], jobs=[demo_job])
