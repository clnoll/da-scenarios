"""Guards the dogfood deploy: if a change to the DA-for-jobs machinery breaks
this code location, this test fails on the PR instead of the location failing
to load in dogfood.
"""

import dagster as dg
from da_scenarios.definitions import defs

EXPECTED_CONDITIONED_JOBS = {
    "unpartitioned_demo_job",
    "implicit_demo_job",
    "explicit_demo_job",
    "checks_demo_job",
    "mixed_demo_job",
    "two_jobs_part_job",
    "two_jobs_unpart_job",
    "asset_and_job_demo_job",
    "any_vs_all_any_job",
    "any_vs_all_all_job",
    "non_root_demo_job",
    "asset_and_job_partitioned_demo_job",
    "any_vs_all_partitioned_any_job",
    "any_vs_all_partitioned_all_job",
    "non_root_partitioned_demo_job",
    "split_sensors_claimed_job",
    "split_sensors_unclaimed_job",
    "split_sensors_partitioned_claimed_job",
    "split_sensors_partitioned_unclaimed_job",
    "user_code_sensor_demo_job",
    "on_cron_demo_job",
    "daily_partitioned_demo_job",
    "multi_asset_config_demo_job",
    "composed_condition_demo_job",
}

EXPECTED_SENSORS = {
    "split_sensors_explicit_sensor",
    "split_sensors_partitioned_explicit_sensor",
}


def test_definitions_load_and_resolve() -> None:
    dg.Definitions.validate_loadable(defs)


def test_all_conditioned_jobs_present() -> None:
    repo = defs.get_repository_def()
    job_names = {job.name for job in repo.get_all_jobs()}
    missing = EXPECTED_CONDITIONED_JOBS - job_names
    assert not missing, f"missing conditioned jobs: {sorted(missing)}"


def test_explicit_sensors_present() -> None:
    repo = defs.get_repository_def()
    sensor_names = {s.name for s in repo.sensor_defs}
    missing = EXPECTED_SENSORS - sensor_names
    assert not missing, f"missing sensors: {sorted(missing)}"
