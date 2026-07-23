# da-scenarios

## Layout

Every scenario lives side by side in ONE repository, namespaced:

- asset keys are prefixed with the case name (`unpartitioned/upstream`, ...)
- each case is its own asset **group**, so the UI's group filter is the case picker
- jobs/sensors are prefixed with the case name (`unpartitioned_demo_job`, ...)

## Sensors to enable

All sensors are daemon-evaluated (host side).

| Sensor                                     | Evaluates                                      |
| ------------------------------------------ | ---------------------------------------------- |
| `default_automation_condition_sensor`      | every conditioned job/asset not claimed below  |
| `split_sensors_explicit_sensor`            | `split_sensors_claimed_job`                    |
| `split_sensors_partitioned_explicit_sensor`| `split_sensors_partitioned_claimed_job` + `claimed_asset` |

## Scenarios

Conventions: "Materialize X" = Assets page (filter by group = case name) →
Materialize, picking the named partition. Ticks are ~30s apart; "tick text" is
the row in the owning sensor's tick history, whose dialog links the requested
runs, and each job's Automation tab shows its evaluations. Every job-launched
run prints `DA_FOR_JOBS | <case> | ...` marker lines to compute logs, and a
whole-job run is ONE run containing all members — never per-asset runs.

State-clearing: nearly every case re-fires by materializing its upstream again
(`eager()` triggers on newly updated parents). The only special one is
`two_jobs` — `missing()` needs the assets to report missing, so to re-fire it
in dogfood, wipe the case's asset materializations from the UI (asset → ⋮ →
Wipe materializations) instead of wiping storage.

| # | Case | Do | Verify in UI | State notes |
|---|------|----|--------------|-------------|
| 1 | `two_jobs` | Nothing — just enable the default sensor | First tick: 3 runs — `two_jobs_part_job` p1 + p2, `two_jobs_unpart_job`; later ticks quiet | Re-fire by wiping the `two_jobs/*` assets' materializations in the UI |
| 2 | `unpartitioned` | Materialize `unpartitioned/upstream` | Next tick "1 job run requested"; ONE `unpartitioned_demo_job` run materializing `b`+`c` together; tick links the run; next ticks quiet | Re-materialize upstream to re-fire |
| 3 | `implicit` | Materialize `implicit/upstream` **p1 only**; later backfill p1+p2 | One run pinned p1 (run tag `dagster/partition: p1`), `b[p1]`+`c[p1]`; p2/p3 untouched. Backfill → one run **per partition** on one tick | Re-materialize any partition |
| 4 | `explicit` | Same as `implicit` | **Identical behavior** to `implicit` — that's the assertion | Same |
| 5 | `checks` | Materialize `checks/upstream` | One run materializes `b`,`c` AND executes `b_check`,`c_check`; Checks tab on `b`/`c` shows passes attributed to the `checks_demo_job` run | Re-materialize upstream |
| 6 | `mixed` | **Backfill ALL of `mixed/upstream` (p1–p3) first**, then re-materialize `upstream[p2]` | Backfill → 3 runs (one per partition), each also materializes unpartitioned `c` (no partition on it) + both checks. Then p2 → one p2 run | Needs the one-time full backfill; if quiet, job evaluation shows `any_deps_missing` on `c` |
| 7 | `asset_and_job` | Materialize `asset_and_job/external` | SAME tick reads "1 materialization, 1 job run requested"; dialog shows both a Requested-materializations table (`a`) and a Requested-job-runs table (`demo_job`) | Re-materialize external |
| 8 | `any_vs_all` | (a) Materialize `upstream_b` alone. (b) Materialize `upstream_b` AND `upstream_c` within one tick window | (a) only `any_vs_all_any_job` fires; `all_job` evaluation "Not requested". (b) both fire on one tick ("2 job runs requested") | eager() doesn't accumulate: upstreams a tick apart will **never** fire `all_job` — expected |
| 9 | `non_root` | (a) Materialize `non_root/side_input`. (b) Materialize `non_root/upstream` | (a) ticks stay quiet — the negative check. (b) one run materializing **both** `b` and `d` | Re-materialize upstream |
| 10 | `asset_and_job_partitioned` | Materialize `external[p1]` | Same tick: `a[p1]` materialization + p1-pinned job run; p2 untouched | Per-partition re-fireable |
| 11 | `any_vs_all_partitioned` | (a) `upstream_b[p1]`. (b) `upstream_b[p1]` + `upstream_c[p2]` in one tick. (c) both upstreams, same partition, one tick | (a) `any_job` p1 only. (b) `any_job` fires for BOTH partitions (2 runs), `all_job` neither. (c) both jobs fire for that partition | Per-partition re-fireable |
| 12 | `non_root_partitioned` | (a) Materialize unpartitioned `side_input`. (b) `upstream[p1]` | (a) no partition fires. (b) one p1 run with `b[p1]`+`d[p1]` | Per-partition re-fireable |
| 13 | `split_sensors` | Enable `split_sensors_explicit_sensor` too. Materialize `upstream_claimed`, then `upstream_unclaimed`, then both | `claimed_job` runs appear ONLY on the explicit sensor's ticks; `unclaimed_job` ONLY on the default sensor's; with both, exactly ONE run per job (no duplicates) | Re-materialize upstreams |
| 14 | `split_sensors_partitioned` | Enable `split_sensors_partitioned_explicit_sensor`. Materialize `upstream_claimed[p1]` | Explicit sensor's tick reads "1 materialization, 1 job run requested" (`claimed_asset[p1]` + p1 `claimed_job` run); default sensor quiet; mirror for `upstream_unclaimed[p1]` on the default sensor | Per-partition re-fireable |
| 15 | `user_code_sensor` | Materialize `user_code_sensor/upstream` (job is on the **default** sensor until the agent-side follow-up lands) | Next default-sensor tick launches ONE run of `user_code_sensor_demo_job` (b+c). Also verify the guard: constructing the docstring's sensor raises "job automation conditions can currently only be evaluated by non-user-code sensors" | Re-materialize upstream |
| 16 | `on_cron` | With ticking underway, materialize `on_cron/upstream` in the **first ~20s of a minute** | A tick later that same minute launches ONE run. Same-minute re-materialization → quiet. At most one run/minute, each needs a fresh upstream update | Late-minute materializations are dead on arrival — materialize again early in a minute |
| 17 | `daily_partitioned` | (a) Materialize `upstream` for the **latest** partition (yesterday). (b) An **older** partition | (a) one run pinned to that date. (b) must NOT fire — evaluation shows the latest-time-window exclusion | Re-fires on latest partition only |
| 18 | `multi_asset_config` | Materialize `multi_asset_config/upstream` | One run: multi-asset op executes ONCE for `m1`+`m2` (log marker), `downstream` metadata shows greeting `hello from job config`, run tags include `repro: multi_asset_config` | Re-materialize upstream |
| 19 | `composed_condition` | Materialize `composed_condition/upstream` | Fires on the first tick after the **next minute boundary** (≤ ~90s), exactly one run — not the immediately following tick | Re-materialize upstream, wait for the boundary |
| 20 | `bare_condition` (guardrail, separate location) | Uncomment `da_scenarios_guardrail` in `locations.yaml` and re-run the `workspace sync` command | The **location shows a load error** — "Failed to resolve asset job bare_condition_demo_job" caused by the wrap-with-`job_root_assets_match` message. Loading cleanly = broken guardrail | `workspace delete-location da_scenarios_guardrail` (or re-comment + sync) when done |

Cross-cutting checks: a tick that requested a job should read "N job run
requested", and no job should ever appear on TWO sensors' tick histories —
rows 1–12 and 15–19 belong exclusively to the default sensor.
