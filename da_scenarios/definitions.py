"""Dogfood test bed for Declarative Automation for Jobs (issue #22159).

This is the deployable twin of the local `da_jobs_repro/` project: every case
from the repro (except `bare_condition`, which must FAIL to load and therefore
cannot share a code location) is built into ONE repository so they can all be
exercised side by side in the `elementl.dogfood` organization.

Namespacing: each case's assets carry `key_prefix=[<case>]` and
`group_name=<case>`, and its jobs/sensors are prefixed `<case>_...`, so the
cases never collide. The per-case semantics are identical to the repro --
see this package's README.md for the step-by-step playbook per case.

Sensor topology:
  - Most jobs land on the DEFAULT automation condition sensor, which is
    evaluated HOST-side (CloudAssetDaemon) -- the primary path under test.
  - `split_sensors*` cases add explicit daemon-evaluated sensors claiming
    specific jobs via the hidden `asset_job_keys` parameter.
  - There is deliberately NO `use_user_code_server=True` sensor: job keys on
    user-code sensors are guarded off at definition time. The
    `user_code_sensor` case keeps its demo job -- on the default sensor for
    now -- as the slot to re-claim from an agent-side sensor once the
    follow-up issue lands.

All sensors default to STOPPED -- enable them in the dogfood UI to start.
"""

from datetime import datetime, timedelta, timezone

import dagster as dg

MARKER = "DA_FOR_JOBS"

JOB_CONDITION = dg.AutomationCondition.all_job_root_assets_match(dg.AutomationCondition.eager())


def _manual_asset(ns: str, name: str, deps: list | None = None) -> dg.AssetsDefinition:
    """An unpartitioned asset with no automation condition, materialized by hand."""

    @dg.asset(name=name, key_prefix=[ns], group_name=ns, deps=deps or [])
    def _asset() -> dg.MaterializeResult:
        print(f"{MARKER} | {ns} | ASSET {name} materializing", flush=True)
        return dg.MaterializeResult(metadata={"case": ns})

    return _asset


def _manual_partitioned_asset(
    ns: str,
    name: str,
    partitions_def: dg.PartitionsDefinition,
    deps: list | None = None,
) -> dg.AssetsDefinition:
    """A partitioned asset with no automation condition, materialized by hand."""

    @dg.asset(
        name=name,
        key_prefix=[ns],
        group_name=ns,
        partitions_def=partitions_def,
        deps=deps or [],
    )
    def _asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        print(
            f"{MARKER} | {ns} | ASSET {name}[{context.partition_key}] materializing",
            flush=True,
        )
        return dg.MaterializeResult(metadata={"case": ns})

    return _asset


def _unpartitioned_case(ns: str = "unpartitioned") -> dg.Definitions:
    """Upstream -> (b, c); demo job on all_job_root_assets_match(eager()).

    Materialize upstream by hand; the next tick launches ONE whole-job run
    materializing b and c together.
    """
    upstream = _manual_asset(ns, "upstream")
    b = _manual_asset(ns, "b", deps=[upstream])
    c = _manual_asset(ns, "c", deps=[upstream])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, c], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[upstream, b, c], jobs=[demo_job])


def _partitioned_case(ns: str, explicit_partitions_def: bool) -> dg.Definitions:
    """Static-partitioned twin (p1/p2/p3); `implicit` infers the partitions def
    from member assets, `explicit` passes it to define_asset_job. Both must
    behave identically: one partition-pinned whole-job run per requested
    partition.
    """
    partitions_def = dg.StaticPartitionsDefinition(["p1", "p2", "p3"])
    upstream = _manual_partitioned_asset(ns, "upstream", partitions_def)
    b = _manual_partitioned_asset(ns, "b", partitions_def, deps=[upstream])
    c = _manual_partitioned_asset(ns, "c", partitions_def, deps=[upstream])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job",
        selection=[b, c],
        partitions_def=partitions_def if explicit_partitions_def else None,
        automation_condition=JOB_CONDITION,
    )
    return dg.Definitions(assets=[upstream, b, c], jobs=[demo_job])


def _checks_case(ns: str = "checks") -> dg.Definitions:
    """Members carry asset checks: the whole-job run must execute the checks
    alongside the materializations.
    """
    upstream = _manual_asset(ns, "upstream")
    b = _manual_asset(ns, "b", deps=[upstream])
    c = _manual_asset(ns, "c", deps=[upstream])

    @dg.asset_check(asset=b)
    def b_check() -> dg.AssetCheckResult:
        print(f"{MARKER} | {ns} | CHECK b_check executing", flush=True)
        return dg.AssetCheckResult(passed=True)

    @dg.asset_check(asset=c)
    def c_check() -> dg.AssetCheckResult:
        print(f"{MARKER} | {ns} | CHECK c_check executing", flush=True)
        return dg.AssetCheckResult(passed=True)

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, c], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[upstream, b, c], asset_checks=[b_check, c_check], jobs=[demo_job])


def _mixed_case(ns: str = "mixed") -> dg.Definitions:
    """Partitioned job with an UNpartitioned member, a check on each member.

    NOTE: the unpartitioned member depends on ALL partitions of upstream and
    eager() includes ~any_deps_missing, so backfill ALL of upstream first.
    """
    partitions_def = dg.StaticPartitionsDefinition(["p1", "p2", "p3"])
    upstream = _manual_partitioned_asset(ns, "upstream", partitions_def)
    b = _manual_partitioned_asset(ns, "b", partitions_def, deps=[upstream])
    c = _manual_asset(ns, "c", deps=[upstream])

    @dg.asset_check(asset=b)
    def b_check() -> dg.AssetCheckResult:
        print(f"{MARKER} | {ns} | CHECK b_check (partitioned asset) executing", flush=True)
        return dg.AssetCheckResult(passed=True)

    @dg.asset_check(asset=c)
    def c_check() -> dg.AssetCheckResult:
        print(f"{MARKER} | {ns} | CHECK c_check (unpartitioned asset) executing", flush=True)
        return dg.AssetCheckResult(passed=True)

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, c], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[upstream, b, c], asset_checks=[b_check, c_check], jobs=[demo_job])


def _two_jobs_case(ns: str = "two_jobs") -> dg.Definitions:
    """A partitioned and an unpartitioned conditioned job side by side using
    missing(): the FIRST tick after enabling the sensor fires one run per
    partition of part_job plus one run of unpart_job, then stays quiet.
    """
    partitions_def = dg.StaticPartitionsDefinition(["p1", "p2"])
    part_member = _manual_partitioned_asset(ns, "part_member", partitions_def)
    unpart_member = _manual_asset(ns, "unpart_member")

    missing_condition = dg.AutomationCondition.all_job_root_assets_match(
        dg.AutomationCondition.missing()
    )
    part_job = dg.define_asset_job(
        f"{ns}_part_job", selection=[part_member], automation_condition=missing_condition
    )
    unpart_job = dg.define_asset_job(
        f"{ns}_unpart_job", selection=[unpart_member], automation_condition=missing_condition
    )
    return dg.Definitions(assets=[part_member, unpart_member], jobs=[part_job, unpart_job])


def _asset_and_job_case(ns: str = "asset_and_job") -> dg.Definitions:
    """An asset-level eager() and a conditioned job under one manual root: one
    materialization of `external` makes BOTH fire on the SAME tick
    ("1 materialization, 1 job run requested").
    """
    external = _manual_asset(ns, "external")

    @dg.asset(
        key_prefix=[ns],
        group_name=ns,
        deps=[external],
        automation_condition=dg.AutomationCondition.eager(),
    )
    def a() -> dg.MaterializeResult:
        print(f"{MARKER} | {ns} | ASSET a (asset-level eager) materializing", flush=True)
        return dg.MaterializeResult(metadata={"case": ns})

    b = _manual_asset(ns, "b", deps=[external])
    c = _manual_asset(ns, "c", deps=[external])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, c], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[external, a, b, c], jobs=[demo_job])


def _any_vs_all_case(ns: str = "any_vs_all") -> dg.Definitions:
    """Two jobs over the SAME members: any_job fires when ONE root is eager;
    all_job needs ALL roots eager on the same tick (eager() does not
    accumulate across ticks).
    """
    upstream_b = _manual_asset(ns, "upstream_b")
    upstream_c = _manual_asset(ns, "upstream_c")
    b = _manual_asset(ns, "b", deps=[upstream_b])
    c = _manual_asset(ns, "c", deps=[upstream_c])

    any_job = dg.define_asset_job(
        f"{ns}_any_job",
        selection=[b, c],
        automation_condition=dg.AutomationCondition.any_job_root_assets_match(
            dg.AutomationCondition.eager()
        ),
    )
    all_job = dg.define_asset_job(
        f"{ns}_all_job",
        selection=[b, c],
        automation_condition=dg.AutomationCondition.all_job_root_assets_match(
            dg.AutomationCondition.eager()
        ),
    )
    return dg.Definitions(assets=[upstream_b, upstream_c, b, c], jobs=[any_job, all_job])


def _non_root_case(ns: str = "non_root") -> dg.Definitions:
    """demo_job = [b, d] with d depending on b (in-job) and side_input (outside).
    Materializing side_input must NOT fire the job; materializing upstream
    fires it and the run materializes BOTH b and d.
    """
    upstream = _manual_asset(ns, "upstream")
    side_input = _manual_asset(ns, "side_input")
    b = _manual_asset(ns, "b", deps=[upstream])
    d = _manual_asset(ns, "d", deps=[b, side_input])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, d], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[upstream, side_input, b, d], jobs=[demo_job])


def _asset_and_job_partitioned_case(ns: str = "asset_and_job_partitioned") -> dg.Definitions:
    """Partitioned twin of asset_and_job (p1/p2): materializing external[p1]
    requests a[p1] AND a p1-pinned demo_job run on the same tick; p2 untouched.
    """
    partitions_def = dg.StaticPartitionsDefinition(["p1", "p2"])
    external = _manual_partitioned_asset(ns, "external", partitions_def)

    @dg.asset(
        key_prefix=[ns],
        group_name=ns,
        partitions_def=partitions_def,
        deps=[external],
        automation_condition=dg.AutomationCondition.eager(),
    )
    def a(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        print(
            f"{MARKER} | {ns} | ASSET a[{context.partition_key}] (asset-level eager) materializing",
            flush=True,
        )
        return dg.MaterializeResult(metadata={"case": ns})

    b = _manual_partitioned_asset(ns, "b", partitions_def, deps=[external])
    c = _manual_partitioned_asset(ns, "c", partitions_def, deps=[external])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, c], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[external, a, b, c], jobs=[demo_job])


def _any_vs_all_partitioned_case(ns: str = "any_vs_all_partitioned") -> dg.Definitions:
    """Partitioned twin of any_vs_all (p1/p2): ANY/ALL evaluate per partition;
    cross-partition upstream updates fire any_job for both partitions and
    all_job for neither.
    """
    partitions_def = dg.StaticPartitionsDefinition(["p1", "p2"])
    upstream_b = _manual_partitioned_asset(ns, "upstream_b", partitions_def)
    upstream_c = _manual_partitioned_asset(ns, "upstream_c", partitions_def)
    b = _manual_partitioned_asset(ns, "b", partitions_def, deps=[upstream_b])
    c = _manual_partitioned_asset(ns, "c", partitions_def, deps=[upstream_c])

    any_job = dg.define_asset_job(
        f"{ns}_any_job",
        selection=[b, c],
        automation_condition=dg.AutomationCondition.any_job_root_assets_match(
            dg.AutomationCondition.eager()
        ),
    )
    all_job = dg.define_asset_job(
        f"{ns}_all_job",
        selection=[b, c],
        automation_condition=dg.AutomationCondition.all_job_root_assets_match(
            dg.AutomationCondition.eager()
        ),
    )
    return dg.Definitions(assets=[upstream_b, upstream_c, b, c], jobs=[any_job, all_job])


def _non_root_partitioned_case(ns: str = "non_root_partitioned") -> dg.Definitions:
    """Partitioned twin of non_root (p1/p2); side_input stays unpartitioned and
    must never fire the job.
    """
    partitions_def = dg.StaticPartitionsDefinition(["p1", "p2"])
    upstream = _manual_partitioned_asset(ns, "upstream", partitions_def)
    side_input = _manual_asset(ns, "side_input")
    b = _manual_partitioned_asset(ns, "b", partitions_def, deps=[upstream])
    d = _manual_partitioned_asset(ns, "d", partitions_def, deps=[b, side_input])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, d], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[upstream, side_input, b, d], jobs=[demo_job])


def _split_sensors_case(ns: str = "split_sensors") -> dg.Definitions:
    """Two conditioned jobs split across two sensors: an explicit sensor claims
    claimed_job via the hidden asset_job_keys parameter; unclaimed_job lands on
    the default sensor. Each job is evaluated by exactly one sensor.
    """
    upstream_claimed = _manual_asset(ns, "upstream_claimed")
    upstream_unclaimed = _manual_asset(ns, "upstream_unclaimed")
    b = _manual_asset(ns, "b", deps=[upstream_claimed])
    c = _manual_asset(ns, "c", deps=[upstream_unclaimed])

    claimed_job = dg.define_asset_job(
        f"{ns}_claimed_job", selection=[b], automation_condition=JOB_CONDITION
    )
    unclaimed_job = dg.define_asset_job(
        f"{ns}_unclaimed_job", selection=[c], automation_condition=JOB_CONDITION
    )
    explicit_sensor = dg.AutomationConditionSensorDefinition(
        f"{ns}_explicit_sensor",
        # empty asset target: this sensor exists purely to claim claimed_job
        target=dg.AssetSelection.keys(),
        asset_job_keys={dg.AssetJobKey(job_name=f"{ns}_claimed_job")},
    )
    return dg.Definitions(
        assets=[upstream_claimed, upstream_unclaimed, b, c],
        jobs=[claimed_job, unclaimed_job],
        sensors=[explicit_sensor],
    )


def _split_sensors_partitioned_case(ns: str = "split_sensors_partitioned") -> dg.Definitions:
    """Partitioned twin of split_sensors (p1/p2) where each sensor ALSO evaluates
    an eager() asset: one upstream partition makes the owning sensor's tick
    request a materialization AND a partition-pinned job run together.
    """
    partitions_def = dg.StaticPartitionsDefinition(["p1", "p2"])
    upstream_claimed = _manual_partitioned_asset(ns, "upstream_claimed", partitions_def)
    upstream_unclaimed = _manual_partitioned_asset(ns, "upstream_unclaimed", partitions_def)

    @dg.asset(
        key_prefix=[ns],
        group_name=ns,
        partitions_def=partitions_def,
        deps=[upstream_claimed],
        automation_condition=dg.AutomationCondition.eager(),
    )
    def claimed_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        print(
            f"{MARKER} | {ns} | ASSET claimed_asset[{context.partition_key}] materializing",
            flush=True,
        )
        return dg.MaterializeResult(metadata={"case": ns})

    @dg.asset(
        key_prefix=[ns],
        group_name=ns,
        partitions_def=partitions_def,
        deps=[upstream_unclaimed],
        automation_condition=dg.AutomationCondition.eager(),
    )
    def unclaimed_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        print(
            f"{MARKER} | {ns} | ASSET unclaimed_asset[{context.partition_key}] materializing",
            flush=True,
        )
        return dg.MaterializeResult(metadata={"case": ns})

    b = _manual_partitioned_asset(ns, "b", partitions_def, deps=[upstream_claimed])
    c = _manual_partitioned_asset(ns, "c", partitions_def, deps=[upstream_unclaimed])

    claimed_job = dg.define_asset_job(
        f"{ns}_claimed_job", selection=[b], automation_condition=JOB_CONDITION
    )
    unclaimed_job = dg.define_asset_job(
        f"{ns}_unclaimed_job", selection=[c], automation_condition=JOB_CONDITION
    )
    explicit_sensor = dg.AutomationConditionSensorDefinition(
        f"{ns}_explicit_sensor",
        target=[claimed_asset],
        asset_job_keys={dg.AssetJobKey(job_name=f"{ns}_claimed_job")},
    )
    return dg.Definitions(
        assets=[upstream_claimed, upstream_unclaimed, claimed_asset, unclaimed_asset, b, c],
        jobs=[claimed_job, unclaimed_job],
        sensors=[explicit_sensor],
    )


def _user_code_sensor_case(ns: str = "user_code_sensor") -> dg.Definitions:
    """Placeholder for agent-side evaluation: `asset_job_keys` +
    `use_user_code_server=True` is guarded off at definition time (the generic
    sensor machinery cannot submit job-entity run requests -- it rewrites them
    onto the implicit asset job), so for now this job is unclaimed and lands on
    the DEFAULT (daemon-evaluated) sensor. When the follow-up issue lands,
    re-add the sensor below.

        dg.AutomationConditionSensorDefinition(
            f"{ns}_sensor",
            target=dg.AssetSelection.keys(),
            use_user_code_server=True,
            asset_job_keys={dg.AssetJobKey(job_name=f"{ns}_demo_job")},
        )
    """
    upstream = _manual_asset(ns, "upstream")
    b = _manual_asset(ns, "b", deps=[upstream])
    c = _manual_asset(ns, "c", deps=[upstream])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, c], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[upstream, b, c], jobs=[demo_job])


def _on_cron_case(ns: str = "on_cron") -> dg.Definitions:
    """all_job_root_assets_match(on_cron(every minute)): cursor-driven "run on a
    schedule once upstream data has landed". Materialize upstream EARLY in a
    minute (sensor already ticking); at most one run per minute, each needing a
    fresh upstream update. Late-minute materializations are dead on arrival.
    """
    upstream = _manual_asset(ns, "upstream")
    b = _manual_asset(ns, "b", deps=[upstream])
    c = _manual_asset(ns, "c", deps=[upstream])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job",
        selection=[b, c],
        automation_condition=dg.AutomationCondition.all_job_root_assets_match(
            dg.AutomationCondition.on_cron("* * * * *")
        ),
    )
    return dg.Definitions(assets=[upstream, b, c], jobs=[demo_job])


def _daily_partitioned_case(ns: str = "daily_partitioned") -> dg.Definitions:
    """Daily time-window partitions (start = 5 days before load): eager() only
    considers the LATEST complete partition. Materializing an OLDER partition
    must NOT fire the job.
    """
    start_date = (datetime.now(timezone.utc) - timedelta(days=5)).strftime("%Y-%m-%d")
    partitions_def = dg.DailyPartitionsDefinition(start_date=start_date)
    upstream = _manual_partitioned_asset(ns, "upstream", partitions_def)
    b = _manual_partitioned_asset(ns, "b", partitions_def, deps=[upstream])
    c = _manual_partitioned_asset(ns, "c", partitions_def, deps=[upstream])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job", selection=[b, c], automation_condition=JOB_CONDITION
    )
    return dg.Definitions(assets=[upstream, b, c], jobs=[demo_job])


def _multi_asset_config_case(ns: str = "multi_asset_config") -> dg.Definitions:
    """@multi_asset member (m1+m2 from ONE op, both roots), string-based
    selection, and job-level config + tags on an unpartitioned job: the run
    executes the op once, uses the job's config value, and carries its tags.
    """

    class DownstreamConfig(dg.Config):
        greeting: str = "default greeting (job config NOT applied)"

    upstream = _manual_asset(ns, "upstream")

    @dg.multi_asset(
        specs=[
            dg.AssetSpec(dg.AssetKey([ns, "m1"]), deps=[upstream], group_name=ns),
            dg.AssetSpec(dg.AssetKey([ns, "m2"]), deps=[upstream], group_name=ns),
        ]
    )
    def multi_root():
        print(f"{MARKER} | {ns} | MULTI_ASSET op executing ONCE for m1+m2", flush=True)
        yield dg.MaterializeResult(asset_key=dg.AssetKey([ns, "m1"]))
        yield dg.MaterializeResult(asset_key=dg.AssetKey([ns, "m2"]))

    @dg.asset(key_prefix=[ns], group_name=ns, deps=[dg.AssetKey([ns, "m1"])])
    def downstream(config: DownstreamConfig) -> dg.MaterializeResult:
        print(
            f"{MARKER} | {ns} | ASSET downstream config.greeting={config.greeting!r}",
            flush=True,
        )
        return dg.MaterializeResult(metadata={"greeting": config.greeting})

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job",
        # string selection, not asset objects
        selection=[f"{ns}/m1", f"{ns}/m2", f"{ns}/downstream"],
        config={"ops": {f"{ns}__downstream": {"config": {"greeting": "hello from job config"}}}},
        tags={"repro": ns},
        automation_condition=JOB_CONDITION,
    )
    return dg.Definitions(assets=[upstream, multi_root, downstream], jobs=[demo_job])


def _composed_condition_case(ns: str = "composed_condition") -> dg.Definitions:
    """Positive guardrail control: all_job_root_assets_match(eager()) &
    cron_tick_passed(every minute) loads fine and fires on the first tick after
    the next minute boundary following an upstream materialization.

    (The NEGATIVE guardrail case -- a bare eager() on a job, which must fail to
    load -- cannot live in this shared location; test it locally or in a
    branch deployment.)
    """
    upstream = _manual_asset(ns, "upstream")
    b = _manual_asset(ns, "b", deps=[upstream])

    demo_job = dg.define_asset_job(
        f"{ns}_demo_job",
        selection=[b],
        automation_condition=(JOB_CONDITION & dg.AutomationCondition.cron_tick_passed("* * * * *")),
    )
    return dg.Definitions(assets=[upstream, b], jobs=[demo_job])


_CASES = [
    _unpartitioned_case(),
    _partitioned_case("implicit", explicit_partitions_def=False),
    _partitioned_case("explicit", explicit_partitions_def=True),
    _checks_case(),
    _mixed_case(),
    _two_jobs_case(),
    _asset_and_job_case(),
    _any_vs_all_case(),
    _non_root_case(),
    _asset_and_job_partitioned_case(),
    _any_vs_all_partitioned_case(),
    _non_root_partitioned_case(),
    _split_sensors_case(),
    _split_sensors_partitioned_case(),
    _user_code_sensor_case(),
    _on_cron_case(),
    _daily_partitioned_case(),
    _multi_asset_config_case(),
    _composed_condition_case(),
]

defs = dg.Definitions.merge(*_CASES)
