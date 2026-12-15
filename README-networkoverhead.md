# NetworkOverhead replica dependencies and cold-start scoring

The `NetworkOverhead` plugin now supports two complementary enhancements. Each has its own switch, and both are disabled by default.

- **M1 — Intra-deployment dependencies.** M1 adds a self-dependency if the workload does not already declare one. Both `Filter` and `Score` then consider assigned replicas of the same workload alongside its declared dependencies.
- **M2 — Cold-start scoring.** When no assigned Pod matches the final dependency list, M2 ranks nodes by the mean outgoing latency reported by the NetworkTopology controller.

**When both are enabled**, M2 checks the dependency list after M1 updates it. For example, if no dependency Pods are assigned yet, M2 can rank nodes for the first replica, A1. Once A1 is assigned, it counts as a dependency for A2, so the scheduler uses dependency costs to score nodes for A2.

## Scheduler configuration

Add the three fields to the `NetworkOverhead` entry under `profiles[].pluginConfig[].args` in `KubeSchedulerConfiguration`. This fragment shows an existing profile with both options enabled.

```yaml
profiles:
  - schedulerName: network-aware-scheduler
    pluginConfig:
      - name: NetworkOverhead
        args:
          namespaces: ["default"]
          weightsName: UserDefined
          networkTopologyName: net-topology-test
          enableIntraDeploymentDependency: true
          intraDeploymentMaxNetworkCost: 20
          enableColdStartOptimization: true
```

| New field | Type | Default | Effect |
| --- | --- | --- | --- |
| `enableIntraDeploymentDependency` | Boolean | `false` | M1 adds one self-dependency if the workload has none. |
| `intraDeploymentMaxNetworkCost` | Integer, 0 to 10000 inclusive | `20` | Sets the maximum network cost for the self-dependency added by M1. Setting this field alone leaves M1 off. |
| `enableColdStartOptimization` | Boolean | `false` | M2 uses `NetworkTopology.status.nodeAverageLatency` when no assigned Pod matches the final dependency list. |

Omitting `intraDeploymentMaxNetworkCost` selects `20`. An explicit `0` sets a zero limit. The limit uses the same cost units as `AppGroup` dependencies. If the AppGroup already declares a self-dependency, its `maxNetworkCost` takes precedence.

See the [argument definitions](apis/config/v1/types.go) and the complete [AppGroup](manifests/appgroup/scheduler-config.yaml) and [NetworkTopology](manifests/networktopology/scheduler-config.yaml) scheduler profiles. Both examples explicitly enable M1 and M2.

## Scheduling flow

`PreFilter` uses the Pod label `appgroup.diktyo.x-k8s.io` to look up the AppGroup and the configured `networkTopologyName` to find the NetworkTopology. Both options require the Pod label `appgroup.diktyo.x-k8s.io.workload` to match a nonempty `spec.workloads[].workload.selector` in that AppGroup. If the workload is unregistered, the plugin keeps its original behavior.

```text
                     Original AppGroup dependencies
                                    |
                                    v
            M1 adds a self-dependency if enabled and missing
                                    |
                                    v
                          Final dependencyList
                                    |
                                    v
                Does any assigned Pod match a dependency?
             +----------------------+------------------+
             |                                         |
            Yes                                       No
             |                                         |
             |                                         v
             |                                  Is M2 enabled?
             |                            +------------+-----------+
             |                           Yes                      No
             v                            v                        v
 Original dependency costs      Mean outgoing latency        Equal scores
             |                            |                        |
             +----------------------+-----+------------------------+
                                    |
                                    v
                        Filter (existing checks)
                                    |
                                    v
                       Score (selected raw values)
                                    |
                                    v
                             NormalizeScore
```

### How M1 changes the dependency list

Suppose workload A depends on B. A1 and A2 are replicas of A. When A2 enters the queue, the original dependency list is `[B]`. M1 changes it to `[B, A]` for this scheduling cycle. The stored AppGroup stays unchanged.

An assigned Pod has a nonempty `spec.nodeName`. For the implicit dependency, the plugin counts replicas in the same namespace on nodes present in the scheduler snapshot. It excludes the incoming Pod, terminating replicas and replicas in the `Succeeded` or `Failed` phase.

`Filter` and `Score` share this list. Each matching replica can contribute to both the dependency counts and the network cost. For a known cross-zone link, a cost at or below the limit counts as satisfied. A higher cost counts as violated. The existing dependency check rejects a node when `violated > satisfied`. For example, one satisfied replica and one violated external dependency give a tie, so the node passes this check. Other filters still apply.

### When M2 uses latency

M2 checks the final dependency list independently of the M1 switch. An unrelated Pod in the same AppGroup cannot prevent a cold start. A matching Pod on the candidate node has a cost of zero and still counts as a match.

`PreFilter` prepares one set of raw values for `Score`. The existing statistics checks in `Filter` still run during a cold start.

- **Match found.** Use the existing dependency costs, even if M2 is enabled.
- **No match, M2 enabled.** Read `status.nodeAverageLatency[node].averageMicroseconds`. The controller computes the mean from outgoing measurements. The scheduler reads it directly.
- **No match, M2 disabled.** All candidates receive zero from this plugin.

A valid latency entry has `measuredPeers > 0` and `averageMicroseconds >= 0`. The scheduler marks a missing or invalid entry internally with `-1`. `NormalizeScore` excludes it from the range and assigns that node zero. If no feasible node has a valid entry, all nodes receive zero. A measured zero is valid.

The [AppGroup lookup](pkg/networkaware/util/util.go) returns the dependencies and workload index in one scan. The [dependency helpers](pkg/networkaware/networkoverhead/dependency_helpers.go) check replicas and matches. The [plugin](pkg/networkaware/networkoverhead/networkoverhead.go) implements the scheduling flow. Paired `BEGIN` and `END` comments identify M1, M2 and shared M1/M2 changes.

## Go tests

### Run package tests

> [!NOTE]
> The `replace` directive in [go.mod](go.mod) must point to the [updated API](https://github.com/certainly-cyber/networktopology-api/tree/node-average-latency) at `../networktopology-api` so the scheduler can compile with `NodeAverageLatency`.

```sh
go test -mod=readonly -count=1 ./pkg/networkaware/... ./apis/config/...
```

### Test 1. Schedule A2 when only A1 is assigned

A depends on B, but no B Pod is assigned. A1 is on N3. The arrows show the three candidates for A2. N2 has the lowest mean latency and N3 has the lowest cost to A1.

```text
                                    [A2] waiting
                                          │
                      ┌───────────────────┼───────────────────┐
                      ▼                   ▼                   ▼
              ┌───── N1 ──────┐   ┌───── N2 ──────┐   ┌───── N3 ──────┐
              │               │   │               │   │     [A1]      │
              └───────────────┘   └───────────────┘   └───────────────┘
Cost to A1            6                   2                   0
Mean latency       5500 µs             3500 µs             4000 µs
```

`TestNetworkOverheadIndependentSwitches` checks the dependency list, Filter counts, raw costs and normalized scores. Each count pair below is `satisfied / violated` per candidate. Vectors follow N1, N2, N3 order.

| M1 | M2 | Dependencies | Counts | Raw values | Normalized scores | Highest score |
| --- | --- | --- | --- | --- | --- | --- |
| Off | Off | `[B]` | 0 / 0 | `[0, 0, 0]` | `[0, 0, 0]` | Tie |
| On | Off | `[B, A]` | 1 / 0 | `[6, 2, 0]` | `[0, 67, 100]` | N3 |
| Off | On | `[B]` | 0 / 0 | `[5500, 3500, 4000]` | `[0, 100, 75]` | N2 |
| On | On | `[B, A]` | 1 / 0 | `[6, 2, 0]` | `[0, 67, 100]` | N3 |

All four cases passed. With M2 alone, A1 does not match `[B]`, so the raw values are microseconds. With both options enabled, A1 matches `[B, A]`, so the raw values are dependency costs. The plugin never adds the two quantities together.

For distinct minimum and maximum costs, `NormalizeScore` computes `100 - floor(100 × (cost - min) / (max - min))`. With M1, N2 scores `100 - floor(100 × 2 / 6) = 67`. With M2 alone, N3 scores `100 - floor(100 × 500 / 2000) = 75`.

### Test 2. Distinguish missing latency from zero

`TestNetworkOverheadNodeAverageLatency` checks which measurements enter normalization. These cases passed.

| Controller values for N1, N2, N3 (µs) | Observed scores | Reason |
| --- | --- | --- |
| `[4000, missing, 1000]` | `[0, 0, 100]` | Only N1 and N3 define the range. |
| `[missing, 0, missing]` | `[0, 100, 0]` | N2 has a valid zero and is the only measured candidate. |
| No entries for the candidates | `[0, 0, 0]` | The plugin has no basis for ranking them. |

## KWOK validation

The scheduler and NetworkTopology controller ran against a four-node KWOK cluster. Each virtual node occupied a separate zone. We used simulated P90 latency samples and checked scheduler logs, Pod bindings and Kubernetes events. These checks cover control-plane decisions only.

### Setup

1. Install the AppGroup CRD and the [updated NetworkTopology CRD](manifests/networktopology/crd.yaml). Run the matching controllers. Label nodes N1 through N4 with distinct zones.
2. Configure `UserDefined` zone costs and supply the controller with the outgoing measurements below. Each row lists destinations in ascending node order, skipping the source. Wait for `status.nodeAverageLatency` to show three measured peers per node.
3. Create four scheduler profiles, one for each pair of switches. Enable `NetworkOverhead` at `preFilter` and `filter`. Use it as the only `score` plugin with weight 1 to isolate its contribution. Omit `intraDeploymentMaxNetworkCost` in these profiles.
4. Use a separate AppGroup per case with the dependency A → B. Bind the peer Pod first when one is required. Create A2 with the corresponding `spec.schedulerName` and required node affinity for the stated candidates.

| Source | Outgoing samples (ms) | Controller mean (µs) | Cost to N3 | Cost to N4 |
| --- | --- | ---: | ---: | ---: |
| N1 | 5, 5.5, 6 | 5500 | 6 | 20 |
| N2 | 3, 3.5, 4 | 3500 | 2 | 21 |
| N3 | 3, 4, 5 | 4000 | 0 | — |
| N4 | 7, 8, 9 | 8000 | — | 0 |

The last two columns show only costs used by the tests. A same-node placement costs zero. For example, N2's mean is `(3 + 3.5 + 4) / 3 = 3.5 ms`, which the controller stores as `3500` µs.

To check a run, inspect the controller output, the node assigned to A2 and the scheduling events. Set the variables to the resource names and namespaces used in your cluster.

```sh
kubectl -n "$TOPOLOGY_NS" get networktopology "$TOPOLOGY" -o jsonpath='{.status.nodeAverageLatency}{"\n"}'
kubectl -n "$APP_NS" get pod "$A2" -o wide
kubectl -n "$APP_NS" describe pod "$A2"
```

### Test 1. Compare the four profiles

Bind A1 to N3 and restrict A2 to N1, N2 and N3. N4 contributes to the means even though it cannot host A2. The scheduler reproduced all four Go test score vectors.

| Profile | Expected outcome | Observed scores (N1, N2, N3) | Bound node |
| --- | --- | --- | --- |
| Both off | Any of the three nodes | `[0, 0, 0]` | N2 in this run |
| M1 only | Prefer A1's node | `[0, 67, 100]` | N3 |
| M2 only | Prefer the lowest mean | `[0, 100, 75]` | N2 |
| M1 and M2 | Use A1 as a dependency | `[0, 67, 100]` | N3 |

The two runs below differ only in the M1 switch. With M2 alone, A2 lands on N2. Enabling M1 makes A1 a dependency, and A2 joins it on N3. Only A1 and A2 are shown.

```text
            ┌──── N1 ────┐  ┌──── N2 ────┐  ┌──── N3 ────┐  ┌──── N4 ────┐
M2 only     │            │  │    [A2]    │  │    [A1]    │  │  excluded  │
            └────────────┘  └────────────┘  └────────────┘  └────────────┘

            ┌──── N1 ────┐  ┌──── N2 ────┐  ┌──── N3 ────┐  ┌──── N4 ────┐
M1 and M2   │            │  │            │  │ [A1] [A2]  │  │  excluded  │
            └────────────┘  └────────────┘  └────────────┘  └────────────┘
```

Selected `PreFilter` log fields show why the placement changed.

```text
intraEnabled=false coldStartEnabled=true dependencies=1 assignedPods=1 coldStart=true scoreEqually=false
intraEnabled=true coldStartEnabled=true dependencies=2 assignedPods=1 coldStart=false scoreEqually=false
```

Both runs saw one assigned Pod. When `dependencies` rose from 1 to 2, A1 became a match and `coldStart` changed to `false`.

Two additional cases confirmed the boundary. With both options enabled and no assigned Pods, A2 went to N2. With M2 alone and only B1 assigned to N3, A2 went to N3 because B was already an explicit dependency.

### Test 2. Check the default limit and explicit self-dependency

Move A1 to N4 and enable both options. N1 reaches A1 at cost 20 and N2 at cost 21. The scheduler profile still omits the limit.

In the first run, node affinity allows only N1 and N2. The arrows show the cost from each candidate to A1. With the default limit of 20, only N1 passes `Filter`.

```text
┌───── N1 ──────┐   ┌───── N2 ──────┐   ┌───── N3 ──────┐   ┌───── N4 ──────┐
│     [A2]      │   │               │   │               │   │     [A1]      │
│     Pass      │   │    Reject     │   │  A2 excluded  │   │  A2 excluded  │
└───────┬───────┘   └───────┬───────┘   └───────────────┘   └───────────────┘
        │                   │                                       ▲
        │                   └────── cost 21 ────────────────────────┤
        └────────────────────────── cost 20 ────────────────────────┘
```

| Allowed candidates | Self-dependency | Expected Filter result | Observed outcome |
| --- | --- | --- | --- |
| N1, N2 | M1 default of 20 | N1 passes at 20. N2 fails at 21. | A2 bound to N1. |
| N2 only | M1 default of 20 | One violation and no satisfied dependency. | A2 stayed Pending with `FailedScheduling`. |
| N2 only | Explicit A → A with `maxNetworkCost: 21` | N2 passes at 21. | A2 bound to N2. |

The rejection event reported `Satisfied: 0 Violated: 1`. Declaring a self-dependency with a limit of 21 admitted the same node. With one feasible node, the scheduler could bind directly without comparing scores.

### Test 3. Check how the scheduler's M1 limit affects Filter

Test 2 used the default limit of 20. Here we set `intraDeploymentMaxNetworkCost` in the scheduler profile to check whether a lower limit can exclude a node and whether an explicit `0` takes effect.

We enabled M1 and disabled M2. The AppGroup declared only A → B. No B Pod was assigned, so M1 made A1 on N3 the only matching dependency for A2. Node affinity restricted A2 to one candidate per run. Within each pair, the cost to A1 stayed fixed and only the configured limit changed.

| Only candidate for A2 | Cost to A1 | Configured limit | Expected Filter result | Observed KWOK outcome |
| --- | ---: | ---: | --- | --- |
| N1 | 6 | 6 | Pass (6 ≤ 6) | A2 bound to N1. |
| N1 | 6 | 5 | Reject (6 > 5) | A2 stayed Pending. |
| N2 | 2 | 2 | Pass (2 ≤ 2) | A2 bound to N2. |
| N2 | 2 | 0 | Reject (2 > 0) | A2 stayed Pending. |

The last two runs isolate the effect of setting the limit to zero. Only N2 can host A2. The link to A1 costs 2 in both runs.

```text
Limit 2    ┌───── N2 ──────┐     cost 2     ┌───── N3 ──────┐
           │     [A2]      │ ─────────────► │     [A1]      │
           └───────────────┘                └───────────────┘
           2 ≤ 2   Filter passes. A2 binds to N2.

Limit 0    ┌───── N2 ──────┐     cost 2     ┌───── N3 ──────┐
           │               │ ─────────────► │     [A1]      │
           └───────────────┘                └───────────────┘
           2 > 0   Filter rejects N2. [A2] stays Pending.
```

Both `FailedScheduling` events reported `Satisfied: 0 Violated: 1`. The last row confirms that an explicit zero is preserved. If the scheduler had applied the default of 20, N2 would have passed at cost 2.
