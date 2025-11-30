## Atlas Scale-Down Safety Toolkit

This repo contains utilities for safely scaling down MongoDB Atlas clusters.

- `scripts/check_and_scale_down.py` – **Python safety engine** that:
  - Fetches cluster metrics from Atlas
  - Applies configurable safety rules from `tierConfig.csv`
  - Submits a PATCH to Atlas only when all conditions are met
- `clusterConfig.json` – per-cluster desired scale-down targets (tier and IOPS)
- `tierConfig.csv` – per-tier capacity and safety thresholds

---

## How the scale-down logic works

### Cluster configuration (`clusterConfig.json`)

Example entry:

```json
{
  "clusterName": "Cluster3",
  "lastTierUpdate": "",
  "lastIopsUpdate": "",
  "baseTier": "M40",
  "scaleDownTier": "M30",
  "baseIops": "",
  "scaleDownIops": ""
}
```

- **`baseTier`**: the “normal” tier for the cluster (what you consider its baseline).
- **`scaleDownTier`**: the tier you want to scale down to when usage is low.
- **`baseIops` / `scaleDownIops`**:
  - If `baseIops` is set and `scaleDownIops` is empty → remove provisioned IOPS (back to default).
  - If `baseIops` and `scaleDownIops` differ → change the IOPS value.
  - If both empty → no IOPS change.
- **`lastTierUpdate` / `lastIopsUpdate`**: maintained by the script to enforce a **6-hour cool-down** between IOPS changes.

Decision per cluster:

- If `baseTier == scaleDownTier` **and** no IOPS change is needed → **skip**.
- Otherwise → run all safety checks and, if they pass, submit a scale-down.

---

### Tier configuration (`tierConfig.csv`)

Header and example:

```text
tier,compare,cpu,ram,connection,iops,cpuTh,ramTh,connTh,iopsTh,STD
M30,M20,2,4,3000,2000,20,0.7,0.7,0.7,1
```

For each `tier`:

- **`tier`**: tier name (e.g. `M30`, `M40`).
- **`compare`**: reference tier (used by other tools; kept here).
- **`cpu`**: CPU “units” for the tier (informational).
- **`ram`**: RAM capacity for the tier (GB).
- **`connection`**: connection limit.
- **`iops`**: IOPS capacity.
- **`cpuTh`**: **absolute CPU % safety threshold** (e.g. 20, 35).
- **`ramTh`**: **fraction of `ram`** as a safety limit (e.g. `0.7` → 70% of RAM).
- **`connTh`**: **fraction of `connection`** as a safety limit.
- **`iopsTh`**: **fraction of `iops`** as a safety limit.
- **`STD`**: **K** in the formula `avg + K * std` (e.g. 1, 2, 0.5).

You tune aggressiveness per tier by changing `STD` and the `*Th` columns.

---

### Metrics collection and statistics

For each cluster the script:

1. Finds the **primary process** for the cluster.
2. Fetches metrics for the last `ATLAS_METRICS_PERIOD` (default `PT30M`):
   - CPU usage (`CPU_USAGE` group, normalized metrics summed).
   - Memory usage (`SYSTEM_MEMORY_USED`).
   - Disk IOPS (`DISK_PARTITION_IOPS_TOTAL`).
   - Connections (`CONNECTIONS`).
3. For each metric it computes:
   - `avg` – average over the window.
   - `std` – standard deviation over the window.

These `avg` and `std` values are used in the safety checks below.

---

### Safety checks (CPU, memory, IOPS, connections)

For each metric, with `STD` from `tierConfig.csv`:

```
valueForCheck = avg + STD * std
```

The script compares **`valueForCheck`** with the limits derived from `tierConfig.csv`.

#### CPU safety

- From metrics: `cpu_avg`, `cpu_std`.
- From CSV: `cpuTh` (absolute CPU % threshold).

`cpuVal = cpu_avg + STD * cpu_std`

If `cpuVal >= cpuTh` → **CPU check fails** → scale-down blocked.

#### Memory safety

- From metrics: `memory_avg_gb`, `memory_std_gb`.
- From CSV: `ram` (GB), `ramTh` (fraction).

`memVal = memory_avg_gb + STD * memory_std_gb`
`memSafeLimit = ram * ramTh`

If `memVal >= memSafeLimit` → **memory check fails**.

#### IOPS safety

- From metrics: `iops_avg`, `iops_std`.
- From CSV: `iops`, `iopsTh`.

If `iopsVal = iops_avg + STD * iops_std` is `>= iops * iopsTh` → **IOPS check fails**.

#### Connections safety

- From metrics: `connections_avg`, `connections_std`.
- From CSV: `connection`, `connTh`.

If `connVal = connections_avg + STD * connections_std` is `>= connection * connTh` → **connections check fails**.

**All** metric checks must pass for the scale-down to continue.

---

### Auto-scaling bounds (min / max instance size)

From the cluster configuration the script reads:

- `replicationSpecs[].regionConfigs[].autoScaling.compute.minInstanceSize`
- `replicationSpecs[].regionConfigs[].autoScaling.compute.maxInstanceSize`
- (Fallback) `providerSettings.autoScaling.compute.minInstanceSize` / `maxInstanceSize`.

If `baseTier != scaleDownTier`:

- Convert `Mxx` to numbers (e.g. `M30` → 30).
- Enforce:
  - `scaleDownTier` ≥ `minInstanceSize`.
  - `scaleDownTier` ≤ `maxInstanceSize`.

This prevents scaling below configured auto-scaling bounds.

---

### IOPS cool-down (6 hours)

If an IOPS change is requested (provisioned IOPS add/remove/change):

- Read `lastIopsUpdate` from `clusterConfig.json`.
- If less than **6 hours** have passed:
  - If both tier + IOPS are changing → proceed with **tier only**, skip IOPS.
  - If only IOPS is changing → **skip** and log a message.
- If IOPS is not changing, skip the time check.

---

### What the script does *not* change

When constructing the PATCH payload to Atlas, the script only modifies:

- `electableSpecs.instanceSize` (replica set node tier)
- `electableSpecs.nodeCount` (replica set node count; currently fixed at 3)
- `electableSpecs.diskIOPS` / `ebsVolumeType` (only if changing provisioned IOPS)
- Compute auto-scaling (`autoScaling.compute`) to allow the requested tier

It **does not touch**:

- `analyticsSpecs` (analytics nodes stay as-is)
- `readOnlySpecs` (dedicated search/read-only nodes stay as-is)
- Disk size (`diskSizeGB`)
- Disk auto-scaling (`autoScaling.diskGB`)

Example: analytics node on `M30` stays at `M30` while electable nodes move from `M40` → `M30`.

---

## Scale-up script (`scripts/check_and_scale_up.py`)

The scale-up script shares the same config files but uses a much simpler decision
tree:

- **Goal**: push clusters back to `baseTier` / `baseIops`.
- **Auto-scaling guardrails**: identical to scale-down (target tier must be
  within the configured `minInstanceSize`/`maxInstanceSize`).
- **6-hour IOPS cool-down**: always checked using `lastIopsUpdate`
  (even if only tier needs to move).
  - Tier + IOPS requested, but last IOPS change < 6h → scale tier only; keep
    current IOPS.
  - Only IOPS requested and < 6h → skip entirely.
  - Only tier requested → the cool-down check is still logged but ignored.
- **Payload safety**:
  - Only `electableSpecs` are modified.
  - Analytics / read-only specs with `nodeCount > 0` stay untouched.
  - Placeholder specs (`nodeCount = 0`) are auto-synced so Atlas doesn’t reject
    the patch for mismatched disk settings.
  - Disk size and disk auto-scaling are never changed.

Because the script no longer uses metrics or `tierConfig.csv` thresholds, it is
effectively an idempotent “return to baseline” action that simply respects the
cool-down timer and Atlas validation rules.

---

## How to run the scripts

Both scripts share the same CLI arguments. Example (scale down):

```bash
cd "/Users/arik.noyman/atlas scale cli"

python3 scripts/check_and_scale_down.py \
  --project-id 6807f16c3b67b24d31fb8bf2 \
  --public-key YOUR_PUBLIC_KEY \
  --private-key YOUR_PRIVATE_KEY \
  --config-file clusterConfig.json \
  --tier-specs tierConfig.csv
```

For scale up, just call `scripts/check_and_scale_up.py` with the same flags.

Common flags:

- `--project-id` – Atlas Project ID (defaults to `ATLAS_PROJECT_ID` env or the hard-coded fallback).
- `--public-key` / `--private-key` – Atlas API keys (flags override env vars `ATLAS_PUBLIC_KEY` / `ATLAS_PRIVATE_KEY`).
- `--config-file` – path to `clusterConfig.json` (default `clusterConfig.json`).
- `--tier-specs` – path to `tierConfig.csv` (default `tierConfig.csv`).
- `--cluster-name` – process only one cluster (useful for testing).

If `--public-key` / `--private-key` are missing and no env vars are set, the script exits with an error.

### Example: run only for Cluster3

```bash
cd "/Users/arik.noyman/atlas scale cli"

python3 scripts/check_and_scale_down.py \
  --project-id 6807f16c3b67b24d31fb8bf2 \
  --public-key YOUR_PUBLIC_KEY \
  --private-key YOUR_PRIVATE_KEY \
  --config-file clusterConfig.json \
  --tier-specs tierConfig.csv \
  --cluster-name Cluster3
```

(Replace the script name with `check_and_scale_up.py` to perform the scale-up evaluation.)

### Example: scale up only Cluster2

```bash
cd "/Users/arik.noyman/atlas scale cli"

python3 scripts/check_and_scale_up.py \
  --project-id 6807f16c3b67b24d31fb8bf2 \
  --public-key YOUR_PUBLIC_KEY \
  --private-key YOUR_PRIVATE_KEY \
  --config-file clusterConfig.json \
  --tier-specs tierConfig.csv \
  --cluster-name Cluster2
```

### Help text

```bash
python3 scripts/check_and_scale_down.py --help
python3 scripts/check_and_scale_up.py --help
```

Both commands print argument descriptions, defaults, and the current metrics sampling window.

---

## Operational notes

- **Dry-run style**:
  - Point `--config-file` to a copy of `clusterConfig.json` and/or run against a staging project.
- **Logging**:
  - All PATCH requests and responses are printed (headers & JSON body, minus auth).
  - Metric summaries and safety outcomes are clearly logged (✓ / ✗ with reasons).
- **Error handling**:
  - Missing metrics (no avg/std) abort the run for that cluster.
  - If Atlas rejects the PATCH, the error is printed and `last*Update` timestamps are **not** updated.

With these scripts you can safely and predictably scale clusters down when usage is low and scale them back up when usage spikes, while preserving analytics/search nodes, disk settings, auto-scaling bounds, and IOPS cool-down requirements.
