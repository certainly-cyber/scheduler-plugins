# NetworkOverhead replica dependencies and cold-start scoring

The `NetworkOverhead` plugin now supports two complementary enhancements. Each has its own switch, and both are disabled by default.

- **M1 — Intra-deployment dependencies.** M1 adds a self-dependency if the workload does not already declare one. Both `Filter` and `Score` then consider assigned replicas of the same workload alongside its declared dependencies.
- **M2 — Cold-start scoring.** When no assigned Pod matches the final dependency list, M2 ranks nodes by the mean outgoing latency reported by the NetworkTopology controller.

**When both are enabled**, M2 checks the dependency list after M1 updates it. For example, if no dependency Pods are assigned yet, M2 can rank nodes for the first replica, A1. Once A1 is assigned, it counts as a dependency for A2, so the scheduler uses dependency costs to score nodes for A2.

The [Online Boutique benchmark on a real Kubernetes cluster](#online-boutique-on-a-real-kubernetes-cluster) shows how these placement decisions affected HTTP response times. We modified two services so that serving a homepage request requires communication between replicas.

## What changed

| Source | Change |
| --- | --- |
| [networkoverhead.go · M1](pkg/networkaware/networkoverhead/networkoverhead.go#L360) | Adds a missing self-dependency to the list shared by Filter and Score. |
| [networkoverhead.go · M2](pkg/networkaware/networkoverhead/networkoverhead.go#L384) | Selects the cold-start path, [reads each node's mean](pkg/networkaware/networkoverhead/networkoverhead.go#L439) and [excludes missing measurements from normalization](pkg/networkaware/networkoverhead/networkoverhead.go#L728). |
| [util.go](pkg/networkaware/util/util.go#L276) and [dependency_helpers.go](pkg/networkaware/networkoverhead/dependency_helpers.go#L31) | Find the workload, exclude invalid replicas and check for an assigned dependency. |
| [Profile arguments](apis/config/v1/types.go#L290), [internal types](apis/config/types.go#L294) and [validation](pkg/networkaware/networkoverhead/networkoverhead.go#L254) | Define the two switches and the M1 limit. [Conversion](apis/config/v1/zz_generated.conversion.go#L366) and deep copies ([v1](apis/config/v1/zz_generated.deepcopy.go#L194), [internal](apis/config/zz_generated.deepcopy.go#L139)) preserve an explicit zero. |
| [AppGroup profile](manifests/appgroup/scheduler-config.yaml#L31), [NetworkTopology profile](manifests/networktopology/scheduler-config.yaml#L31) and [CRD](manifests/networktopology/crd.yaml#L220) | Show the three options and define the per-node latency status. |
| [go.mod](go.mod#L193), [image build script](hack/build-images.sh#L51) and Dockerfiles for the [scheduler](build/scheduler/Dockerfile#L19) and [controller](build/controller/Dockerfile#L19) | Include the sibling NetworkTopology API in local and container builds. |
| [Configuration tests](apis/config/scheme/networkoverhead_test.go#L33) and [scoring tests](pkg/networkaware/networkoverhead/dependency_scoring_test.go#L452) | Check profile decoding, dependency matching, cost limits and normalized scores. |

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
            Check for an assigned Pod matching a dependency
             +----------------------+------------------+
             |                                         |
           Match                                    No match
             |                                         |
             |                                         v
             |                                    M2 setting
             |                            +------------+-----------+
             |                         Enabled                 Disabled
             v                            v                        v
 Original dependency costs      Mean outgoing latency        Equal scores
             |                            |                        |
             +----------------------+-----+------------------------+
                                    |
                                    v
                        Filter (existing checks)
                                    |
                                    v
                                  Score 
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

## Shared latency matrix

The [matrix in the Go tests](pkg/networkaware/networkoverhead/dependency_scoring_test.go#L53) gives the outgoing P90 latency in milliseconds from each row to each column. In these tests, each node has its own zone and **one `UserDefined` cost unit equals one millisecond**. This is a choice for the test data. The scheduler applies no unit conversion to dependency costs.

| Source | To N1 (ms) | To N2 (ms) | To N3 (ms) | To N4 (ms) | Mean (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| N1 | — | 10 | 6 | 20 | 12000 |
| N2 | 1 | — | 2 | 21 | 8000 |
| N3 | 6 | 2 | — | 19 | 9000 |
| N4 | 20 | 21 | 19 | — | 20000 |

For example, the cost from N2 to A1 is 2 when A1 is on N3 and 21 when A1 is on N4. Its mean is `(1 + 2 + 21) / 3 = 8 ms = 8000 µs`. The direction matters. N1 → N2 costs 10 and N2 → N1 costs 1. The diagonal has zero placement cost and is excluded from the mean.

The [Go tests](pkg/networkaware/networkoverhead/dependency_scoring_test.go#L66) build the zone costs and simulate controller status from these rows. To repeat the same cases in [KWOK](#kwok-validation), enter the same values in the Netperf ConfigMap and the `UserDefined` weights. The controller calculates the means from the ConfigMap.

## Go tests

### Run package tests

> [!NOTE]
> The `replace` directive in [go.mod](go.mod) must point to the [updated API](https://github.com/certainly-cyber/networktopology-api/tree/node-average-latency) at `../networktopology-api` so the scheduler can compile with `NodeAverageLatency`.

```sh
go test -mod=readonly -count=1 ./pkg/networkaware/... ./apis/config/...
```

### Test 1. Schedule A2 when only A1 is assigned

A depends on B, but no B Pod is assigned. A1 is on N3. The arrows show the three candidates for A2. N4 contributes to the means but cannot host A2 in this case. N2 has the lowest mean latency and N3 has the lowest cost to A1.

```text
                                    [A2] waiting
                                          │
                      ┌───────────────────┼───────────────────┐
                      ▼                   ▼                   ▼
              ┌───── N1 ──────┐   ┌───── N2 ──────┐   ┌───── N3 ──────┐
              │               │   │               │   │     [A1]      │
              └───────────────┘   └───────────────┘   └───────────────┘
Cost to A1            6                   2                   0
Mean latency       12000 µs            8000 µs             9000 µs
```

`TestNetworkOverheadIndependentSwitches` checks the dependency list, Filter counts, raw costs and normalized scores. Each count pair below is `satisfied / violated` per candidate. Vectors follow N1, N2, N3 order.

| M1 | M2 | Dependencies | Counts | Raw values | Normalized scores | Highest score |
| --- | --- | --- | --- | --- | --- | --- |
| Off | Off | `[B]` | 0 / 0 | `[0, 0, 0]` | `[0, 0, 0]` | Tie |
| On | Off | `[B, A]` | 1 / 0 | `[6, 2, 0]` | `[0, 67, 100]` | N3 |
| Off | On | `[B]` | 0 / 0 | `[12000, 8000, 9000]` | `[0, 100, 75]` | N2 |
| On | On | `[B, A]` | 1 / 0 | `[6, 2, 0]` | `[0, 67, 100]` | N3 |

All four cases passed. With M2 alone, A1 does not match `[B]`, so the raw values are microseconds. With both options enabled, A1 matches `[B, A]`, so the raw values are dependency costs. The plugin never adds the two quantities together.

For distinct minimum and maximum costs, `NormalizeScore` computes `100 - floor(100 × (cost - min) / (max - min))`. With M1, N2 scores `100 - floor(100 × 2 / 6) = 67`. With M2 alone, N3 scores `100 - floor(100 × 1000 / 4000) = 75`.

### Test 2. Distinguish missing latency from zero

`TestNetworkOverheadNodeAverageLatency` injects missing and zero readings to check which values enter normalization. These cases passed.

| Controller values for N1, N2, N3 (µs) | Observed scores | Reason |
| --- | --- | --- |
| `[12000, missing, 9000]` | `[0, 0, 100]` | Only N1 and N3 define the range. |
| `[missing, 0, missing]` | `[0, 100, 0]` | N2 has a valid zero and is the only measured candidate. |
| No entries for the candidates | `[0, 0, 0]` | The plugin has no basis for ranking them. |

## KWOK validation

### Setup

1. Use four Ready nodes in distinct zones. Set each node's `kubernetes.io/hostname` and `topology.kubernetes.io/zone` labels to its name. We refer to the four nodes as N1 through N4. The setup example uses `n1` through `n4` as placeholders for the actual names.
2. Install the [AppGroup CRD](manifests/appgroup/crd.yaml) and the [NetworkTopology CRD](manifests/networktopology/crd.yaml). Run the AppGroup controller, the [NetworkTopology controller with latency support](https://github.com/certainly-cyber/networktopology-controller/tree/node-average-latency) and the scheduler from this branch outside the virtual nodes. Point them at the KWOK API server.
3. Create a ConfigMap and a NetworkTopology in the same namespace. Set `spec.configmapName` to the ConfigMap name. For each of the 12 directed links, enter the latency in both resources as shown below. Omit the diagonal and leave optional topology statistics unset. We used `netperf-sched-matrix` and `nt-sched-matrix` in `diktyo-nt-test`, with Pods and AppGroups in `diktyo-sched-test`.
4. Configure four profiles with distinct `schedulerName` values, one for each combination of M1 and M2. Set `namespaces` to cover the AppGroup and NetworkTopology, `networkTopologyName` to your resource name and `weightsName` to `UserDefined`. Enable `NetworkOverhead` at `preFilter` and `filter`. At `score` only, disable the default plugins and enable just `NetworkOverhead` with weight 1. Omit `intraDeploymentMaxNetworkCost` unless a test specifies it.

**Enter each link twice.** For N1 → N3, set the ConfigMap key `netperf.p90.latency.milliseconds.origin.n1.destination.n3` to the string `"6"`. In `spec.weights`, add a `UserDefined` entry with a `topologyList` item for `topologyKey: topology.kubernetes.io/zone`. Under `originList`, give origin `n1` a `costList` item with `destination: n3` and `networkCost: 6`. Group destinations by origin and sort both lists by name.

| Source | Outgoing samples (ms) | Controller mean (µs) | Cost to N3 | Cost to N4 |
| --- | --- | ---: | ---: | ---: |
| N1 | 10, 6, 20 | 12000 | 6 | 20 |
| N2 | 1, 2, 21 | 8000 | 2 | 21 |
| N3 | 6, 2, 19 | 9000 | 0 | 19 |
| N4 | 20, 21, 19 | 20000 | 19 | 0 |

Each row lists destinations in N1 to N4 order, skipping the source. For N1, the three links cost 10, 6 and 20, so the mean is `(10 + 6 + 20) / 3 = 12 ms`. Before scheduling, check `status.nodeAverageLatency` for the four means above and `measuredPeers: 3` on each node.

**Prepare each case.** Create a fresh AppGroup with `numMembers: 2` and `topologySortingAlgorithm: AlternateKahn`. Define two Deployment workloads with selectors `a` and `b`. Give A a dependency on B with `maxNetworkCost: 80`. Label every Pod with `appgroup.diktyo.x-k8s.io` set to the group name and `appgroup.diktyo.x-k8s.io.workload` set to its selector. Leave B unassigned unless the case calls for B1.

Bind any peer first with `spec.nodeName`. Once the peer is Running, create A2 with `spec.schedulerName` set to the profile under test. Leave `spec.nodeName` unset on A2 and use required node affinity on `kubernetes.io/hostname` to restrict the candidates.

**Check placement.** Before deleting each case, inspect A2's `spec.nodeName` with `kubectl get pod` and its scheduling events with `kubectl describe pod`. For score comparisons, start the scheduler with `--v=6` and match scores by node name. A tie at zero can skip the final normalization log. The scheduler can bind directly when only one node passes all filters.

### Test 1. Compare the four profiles

We bound A1 to N3 and allowed A2 on N1, N2 and N3. N4 contributed to the means even though it could not host A2. Each profile ran with a fresh AppGroup. All four score vectors matched the Go tests. The table lists values in N1, N2, N3 order.

| Profile | Raw values | Normalized scores | A2 placement |
| --- | --- | --- | --- |
| Both off | `[0, 0, 0]` | `[0, 0, 0]` | N1 in this run (three-way tie) |
| M1 only | `[6, 2, 0]` cost units | `[0, 67, 100]` | N3 |
| M2 only | `[12000, 8000, 9000]` µs | `[0, 100, 75]` | N2 |
| M1 and M2 | `[6, 2, 0]` cost units | `[0, 67, 100]` | N3 |

```text
            ┌──── N1 ────┐  ┌──── N2 ────┐  ┌──── N3 ────┐  ┌──── N4 ────┐
M2 only     │            │  │    [A2]    │  │    [A1]    │  │  excluded  │
            └────────────┘  └────────────┘  └────────────┘  └────────────┘

            ┌──── N1 ────┐  ┌──── N2 ────┐  ┌──── N3 ────┐  ┌──── N4 ────┐
M1 and M2   │            │  │            │  │ [A1] [A2]  │  │  excluded  │
            └────────────┘  └────────────┘  └────────────┘  └────────────┘
```

The `PreFilter` logs showed why the placement changed. With M2 alone, A1 did not match `[B]`, so `coldStart=true` and N2 won on mean latency. Enabling M1 expanded the list to `[B, A]`. A1 matched, `coldStart` changed to `false` and A2 joined A1 on N3 at zero cost.

Two more cases checked when M2 applied. With both options enabled and no assigned peer, A2 went to N2. With M2 alone and only B1 on N3, A2 went to N3 because B was an explicit dependency.

### Test 2. Check the default limit and an explicit self-dependency

We enabled both options, bound A1 to N4 and omitted the profile limit. The cost to A1 was 20 from N1 and 21 from N2. The diagram shows the first case, with both nodes allowed by affinity.

```text
┌───── N1 ──────┐   ┌───── N2 ──────┐   ┌───── N3 ──────┐   ┌───── N4 ──────┐
│     [A2]      │   │               │   │               │   │     [A1]      │
│     Pass      │   │    Reject     │   │  A2 excluded  │   │  A2 excluded  │
└───────┬───────┘   └───────┬───────┘   └───────────────┘   └───────────────┘
        │                   │                                       ▲
        │                   └────── cost 21 ────────────────────────┤
        └────────────────────────── cost 20 ────────────────────────┘
```

| Candidates for A2 | Self-dependency | Observed outcome |
| --- | --- | --- |
| N1, N2 | M1 default of 20 | N1 passed at 20 and N2 failed at 21. A2 bound to N1. |
| N2 only | M1 default of 20 | A2 remained Pending with `FailedScheduling`. |
| N2 only | Explicit A → A with `maxNetworkCost: 21` in the AppGroup | N2 passed at 21 and A2 bound to N2. |

The rejection event reported `Satisfied: 0 Violated: 1`. Declaring A → A with a limit of 21 admitted the same node at the same cost. M1 preserved the explicit limit.

### Test 3. Override the M1 limit in the scheduler profile

We enabled M1 only, declared just A → B and bound A1 to N3. We used four additional scheduler profiles, each with a different `intraDeploymentMaxNetworkCost`. Within each pair, the candidate and its cost stayed the same.

| Only candidate for A2 | Cost to A1 | Configured limit | Observed outcome |
| --- | ---: | ---: | --- |
| N1 | 6 | 6 | A2 bound to N1 because 6 ≤ 6. |
| N1 | 6 | 5 | A2 remained Pending because 6 > 5. |
| N2 | 2 | 2 | A2 bound to N2 because 2 ≤ 2. |
| N2 | 2 | 0 | A2 remained Pending because 2 > 0. |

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

Both `FailedScheduling` events reported `Satisfied: 0 Violated: 1`. The last pair shows that the scheduler honored an explicit zero. If it had used the default of 20, N2 would have passed at cost 2 in both cases.

## Online Boutique on a real Kubernetes cluster

The [online-shopping repository](https://github.com/certainly-cyber/online-shopping) contains the modified versions of `productcatalogservice` and `currencyservice` used in all four configurations.

### Experimental environment

The experiment used **seven Linux/amd64 nodes**, one per zone (`z1` through `z7`).

| Component | Configuration |
| --- | --- |
| NetworkOverhead | Weight 5, M1 cost limit 20. Both switches were off for the original Diktyo baseline. |
| NetworkTopology | All four profiles used the same modeled link costs and mean outgoing latencies. Each mean covered the other six nodes. |
| Network delay | We used Linux `tc netem` to add 15 ms of egress delay to z6 and z7, the two nodes with the highest modeled mean outgoing latencies (15.942 and 11.726 ms, respectively). |

Measured round-trip times from z1 ranged from 15.60 to 16.50 ms for z6 and from 15.15 to 15.60 ms for z7. The median round-trip time from z1 to z4 was about 0.20 ms.

### How we measured application performance

Locust 2.43.0 sent requests to the in-cluster frontend. The [Online Boutique workload](https://github.com/GoogleCloudPlatform/microservices-demo/blob/5b608cb1dfe317d05e4f1bb8c99b7618452fde87/src/loadgenerator/locustfile.py) covers the homepage, product browsing, currency changes, cart operations and checkout.

We simulated **50 concurrent users** with a ramp-up rate of 10 users per second. Users waited 1–10 seconds between tasks. Each measurement covered about 90 seconds after a 20-second warm-up.

### Replica placement

Changing the M1 and M2 settings affected where the scheduler placed the ProductCatalog and Currency replicas. The diagrams show where each pair ran under the four configurations. The numbers identify the first and second replicas of each service. Arrows mark peer reads that cross nodes.

#### 1. Original Diktyo

```text
z6 (higher mean)                    z7 (higher mean)
ProductCatalog1    <------------>   ProductCatalog2
Currency1          <------------>   Currency2
```

With both options off, NetworkOverhead gave every candidate the same score. Both first replicas ran on z6 and both second replicas on z7. Each service needed a cross-node read to return its full list.

#### 2. Diktyo + M1

```text
z6 (higher mean)                    z7 (higher mean)
ProductCatalog1                     Currency1
ProductCatalog2                     Currency2
```

With M1 enabled, the second replica of each service depended on the first. Both product catalog replicas ran on z6, and both currency replicas ran on z7. Peer reads stayed on the same node within each service. With M2 disabled, mean outgoing latency did not influence the placement of the first replicas.

#### 3. Diktyo + M2

```text
z1 (lower mean)                     z4 (lower mean)
ProductCatalog1    <------------>   ProductCatalog2
Currency1          <------------>   Currency2
```

With M1 off, the first replica did not count as a dependency for the second. M2 therefore ranked nodes by mean outgoing latency for all four Pods. Both z1 and z4 scored 100 after normalization. Each pair communicated across these two low-latency nodes.

#### 4. Diktyo + M1 + M2

```text
z1 (lower mean)                     z4 (lower mean)
ProductCatalog1                     Currency1
ProductCatalog2                     Currency2
```

M2 favored z1 and z4 for the first replicas. M1 then made each first replica a dependency for its sibling. Both catalog replicas ran on z1 and both currency replicas on z4, keeping peer reads local within each service.

### Locust results

Each row reports one selected run with 50 concurrent users. Latencies are in milliseconds, and RPS measures HTTP requests per second. Locust recorded no HTTP failures across the 3,585 requests in these four runs.

| Placement | Requests | Mean (ms) | P50 | P95 | P99 | RPS | Failure rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original Diktyo | 856 | 629.92 | 530 | 1200 | 1700 | 9.58 | 0% |
| Diktyo + M1 | 900 | 395.30 | 340 | 710 | 990 | 10.08 | 0% |
| Diktyo + M2 | 904 | 336.12 | 290 | 640 | 930 | 10.13 | 0% |
| **Diktyo + M1 + M2** | **925** | **333.88** | **290** | **580** | **850** | **10.35** | **0%** |

**Mean HTTP response time (ms)**

```text
Original Diktyo  ██████████████████████████████  629.92
M1               ███████████████████             395.30
M2               ████████████████                336.12
M1 + M2          ████████████████                333.88
```

Compared with the original Diktyo layout, mean response time fell by **37.25% with M1**, **46.64% with M2** and **47.00% with both**.

With M2 alone, the median round-trip time between z1 and z4 was just 0.20 ms. Keeping each replica pair on the same node with M1 saved little additional network time. This also helps explain why the performance gain of M1 + M2 over M2 alone was less noticeable.
