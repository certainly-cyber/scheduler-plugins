/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package networkoverhead

import (
	"context"
	"fmt"
	"testing"

	ag "github.com/diktyo-io/appgroup-api/pkg/apis/appgroup/v1alpha1"
	nt "github.com/diktyo-io/networktopology-api/pkg/apis/networktopology/v1alpha1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	pluginconfig "sigs.k8s.io/scheduler-plugins/apis/config"
	networkawareutil "sigs.k8s.io/scheduler-plugins/pkg/networkaware/util"
)

// ===== BEGIN M1/M2 =====

// N4 contributes to the means but is outside the three-node scoring set.
const scoringCandidateCount = 3

type dependencyTestHandle struct {
	fwk.Handle
	snapshot fwk.SharedLister
}

func (h dependencyTestHandle) SnapshotSharedLister() fwk.SharedLister { return h.snapshot }

// Rows are sources and columns are destinations. Each millisecond is one
// UserDefined cost unit. Return a copy so tests can change individual links.
func dependencyLatencies() [4][4]int64 {
	return [4][4]int64{
		{0, 10, 6, 20},
		{1, 0, 2, 21},
		{6, 2, 0, 19},
		{20, 21, 19, 0},
	}
}

func dependencyTestTopology() *nt.NetworkTopology {
	return topologyFromLatency(dependencyLatencies())
}

func topologyFromLatency(ms [4][4]int64) *nt.NetworkTopology {
	var origins nt.OriginList
	averages := make(map[string]nt.NodeLatency, len(ms))
	for i, row := range ms {
		var costs nt.CostList
		var sum int64
		for j, value := range row {
			if i == j {
				continue
			}
			costs = append(costs, nt.CostInfo{Destination: fmt.Sprintf("Z%d", j+1), NetworkCost: value})
			sum += value
		}
		origins = append(origins, nt.OriginInfo{Origin: fmt.Sprintf("Z%d", i+1), CostList: costs})
		// Simulate controller status. Exclude only the diagonal and round once.
		peers := int64(len(costs))
		averages[fmt.Sprintf("n%d", i+1)] = nt.NodeLatency{
			AverageMicroseconds: (sum*1000 + peers/2) / peers,
			MeasuredPeers:       peers,
		}
	}
	return &nt.NetworkTopology{
		ObjectMeta: metav1.ObjectMeta{Name: "nt", Namespace: "default", UID: "nt-uid"},
		Status:     nt.NetworkTopologyStatus{NodeAverageLatency: averages},
		Spec: nt.NetworkTopologySpec{Weights: nt.WeightList{{
			Name: "UserDefined", TopologyList: nt.TopologyList{{
				TopologyKey: nt.NetworkTopologyZone, OriginList: origins,
			}},
		}}},
	}
}

func dependencyTestPod(selector, name, host string) *v1.Pod {
	p := makePodAllocated(selector, name, host, 0, "basic", nil, nil)
	p.Namespace = "default"
	return p
}

func runDependencyScoring(t *testing.T, intra, cold bool, group *ag.AppGroup, topology *nt.NetworkTopology, pod *v1.Pod, peers ...*v1.Pod) (*NetworkOverhead, *framework.CycleState, *testSharedLister) {
	t.Helper()
	return runDependencyScoringWithLimit(t, intra, cold, nil, group, topology, pod, peers...)
}

func runDependencyScoringWithLimit(t *testing.T, intra, cold bool, limit *int64, group *ag.AppGroup, topology *nt.NetworkTopology, pod *v1.Pod, peers ...*v1.Pod) (*NetworkOverhead, *framework.CycleState, *testSharedLister) {
	t.Helper()
	nodes := []*v1.Node{
		st.MakeNode().Name("n1").Label(v1.LabelTopologyZone, "Z1").Obj(),
		st.MakeNode().Name("n2").Label(v1.LabelTopologyZone, "Z2").Obj(),
		st.MakeNode().Name("n3").Label(v1.LabelTopologyZone, "Z3").Obj(),
		st.MakeNode().Name("n4").Label(v1.LabelTopologyZone, "Z4").Obj(),
	}
	snapshot := newTestSharedLister(nil, nodes)
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for _, peer := range peers {
		if err := indexer.Add(peer); err != nil {
			t.Fatal(err)
		}
	}
	pl := &NetworkOverhead{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(group, topology).Build(),
		handle: dependencyTestHandle{snapshot: snapshot}, podLister: corelisters.NewPodLister(indexer),
		namespaces: []string{"default"}, ntName: "nt", weightsName: "UserDefined",
		enableIntraDeploymentDependency: intra,
		intraDeploymentMaxNetworkCost:   limit,
		enableColdStartOptimization:     cold,
	}
	state := framework.NewCycleState()
	if _, s := pl.PreFilter(context.Background(), state, pod, snapshot.nodeInfos); !s.IsSuccess() {
		t.Fatal(s)
	}
	return pl, state, snapshot
}

func TestNetworkOverheadPlacement(t *testing.T) {
	// p1 -> p2 -> p3. Original same-host cost in this PR is zero.
	type scores = [scoringCandidateCount]int64
	b := dependencyTestPod("p2", "b", "n1")
	a1 := dependencyTestPod("p1", "a1", "n2")
	a2 := dependencyTestPod("p1", "a2", "n2")
	split := []*v1.Pod{b, a1, a2}
	other := dependencyTestPod("p3", "unrelated", "n3")
	foreign := dependencyTestPod("p3", "foreign", "n3")
	foreign.Namespace = "other"
	done := dependencyTestPod("p3", "finished", "n1")
	done.Status.Phase = v1.PodSucceeded
	terminating := dependencyTestPod("p3", "terminating", "n2")
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	for _, tc := range []struct {
		name            string
		intra, cold     bool
		workload        string
		peers           []*v1.Pod
		raw, normalized scores
	}{
		{"off-first", false, false, "p3", nil, scores{}, scores{}},
		{"intra-first", true, false, "p3", nil, scores{}, scores{}},
		{"cold-first", false, true, "p3", nil, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"first-no-edges", true, true, "p3", nil, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"first-with-edges", true, true, "p1", nil, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"unrelated-and-pending", true, true, "p1", []*v1.Pod{other, dependencyTestPod("p2", "pending", "")}, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"same-name-or-other-namespace", true, true, "p3", []*v1.Pod{foreign, dependencyTestPod("p3", "incoming", "n1")}, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"stale-replicas", true, true, "p3", []*v1.Pod{done, terminating, dependencyTestPod("p3", "gone", "removed-node")}, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"off-replica", false, false, "p3", []*v1.Pod{other}, scores{}, scores{}},
		{"intra-replica", true, false, "p3", []*v1.Pod{other}, scores{6, 2, 0}, scores{0, 67, 100}},
		{"cold-replica", false, true, "p3", []*v1.Pod{other}, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"intra-stale", true, false, "p3", []*v1.Pod{done, terminating}, scores{}, scores{}},
		{"cold-unrelated", false, true, "p1", []*v1.Pod{other, dependencyTestPod("p2", "pending", "")}, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"intra-unrelated", true, false, "p1", []*v1.Pod{other}, scores{}, scores{}},
		{"only-replica", true, true, "p3", []*v1.Pod{other}, scores{6, 2, 0}, scores{0, 67, 100}},
		{"explicit-only", true, true, "p1", []*v1.Pod{b}, scores{0, 1, 6}, scores{100, 84, 0}},
		{"off-split", false, false, "p1", split, scores{0, 1, 6}, scores{100, 84, 0}},
		{"intra-split", true, false, "p1", split, scores{20, 1, 10}, scores{0, 100, 53}},
		{"cold-split", false, true, "p1", split, scores{0, 1, 6}, scores{100, 84, 0}},
		{"cold-unknown", false, true, "unlisted", nil, scores{}, scores{}},
		{"on-split", true, true, "p1", split, scores{20, 1, 10}, scores{0, 100, 53}},
		{"unknown-workload", true, true, "unlisted", []*v1.Pod{b}, scores{}, scores{}},
		{"missing-selector", true, true, "", nil, scores{}, scores{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := dependencyTestPod(tc.workload, "incoming", "")
			group := GetAppGroupCRBasic()
			group.Spec.Workloads[0].Dependencies[0].MaxNetworkCost = 20
			pl, state, snapshot := runDependencyScoring(t, tc.intra, tc.cold, group, dependencyTestTopology(), pod, tc.peers...)
			var got scores
			var list fwk.NodeScoreList
			for i, n := range snapshot.nodes[:scoringCandidateCount] {
				info := snapshot.nodeInfoMap[n.Name]
				if s := pl.Filter(context.Background(), state, pod, info); !s.IsSuccess() {
					t.Fatal(n.Name, s)
				}
				c, s := pl.Score(context.Background(), state, pod, info)
				if !s.IsSuccess() {
					t.Fatal(s)
				}
				got[i] = c
				list = append(list, fwk.NodeScore{Name: n.Name, Score: c})
			}
			if got != tc.raw {
				t.Fatalf("costs %v, want %v", got, tc.raw)
			}
			if s := pl.NormalizeScore(context.Background(), state, pod, list); !s.IsSuccess() {
				t.Fatal(s)
			}
			for i, n := range list {
				got[i] = n.Score
			}
			if got != tc.normalized {
				t.Fatalf("scores %v, want %v", got, tc.normalized)
			}
			t.Logf("costs %v -> scores %v", tc.raw, got)
		})
	}
}

func TestNetworkOverheadSharedDependencies(t *testing.T) {
	// At n1 the cost to b@n2 is 10, above the external limit of 3.
	pod := dependencyTestPod("p1", "incoming", "")
	b := dependencyTestPod("p2", "b", "n2")
	a1 := dependencyTestPod("p1", "a1", "n1")
	a2 := dependencyTestPod("p1", "a2", "n1")
	// p3 stays in the scheduled list, but neither the cost nor the counts include it.
	peers := []*v1.Pod{b, a1, a2, dependencyTestPod("p3", "c", "n3")}
	for _, tc := range []struct {
		name                      string
		intra, cold               bool
		peers                     []*v1.Pod
		satisfied, violated, cost int64
		code                      fwk.Code
	}{
		{"off", false, false, peers, 0, 1, 10, fwk.Unschedulable},
		{"cold-only", false, true, peers, 0, 1, 10, fwk.Unschedulable},
		{"one-replica-ties", true, false, peers[:2], 1, 1, 10, fwk.Success},
		{"two-replicas", true, false, peers, 2, 1, 10, fwk.Success},
		{"both", true, true, peers, 2, 1, 10, fwk.Success},
		{"remote-replica", true, true, []*v1.Pod{b, dependencyTestPod("p1", "a", "n3")}, 1, 1, 16, fwk.Success},
		{"more-violations", true, true, []*v1.Pod{a1, b, dependencyTestPod("p2", "b2", "n2")}, 1, 2, 20, fwk.Unschedulable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := GetAppGroupCRBasic()
			group.Spec.Workloads[0].Dependencies[0].MaxNetworkCost = 3
			pl, state, nodes := runDependencyScoring(t, tc.intra, tc.cold, group, dependencyTestTopology(), pod, tc.peers...)
			data, err := getPreFilterState(state)
			if err != nil {
				t.Fatal(err)
			}
			if len(data.scheduledList) != len(tc.peers) {
				t.Fatalf("scheduled list lost assigned pods: %v", data.scheduledList)
			}
			if tc.intra {
				if len(data.dependencyList) != 2 {
					t.Fatalf("expected one external and one self-dependency for %d peers, got %v %v",
						len(tc.peers), data.dependencyList, data.scheduledList)
				}
			} else if len(data.dependencyList) != 1 {
				t.Fatalf("unexpected self-dependency: %v", data.dependencyList)
			}
			if len(data.appGroup.Spec.Workloads[0].Dependencies) != 1 {
				t.Fatal("the cycle-local dependency changed the AppGroup")
			}
			satisfied, violated, cost := data.satisfiedMap["n1"], data.violatedMap["n1"], data.finalCostMap["n1"]
			status := pl.Filter(context.Background(), state, pod, nodes.nodeInfoMap["n1"])
			t.Logf("n1: satisfied=%d violated=%d cost=%d filter=%v", satisfied, violated, cost, status.Code())
			if satisfied != tc.satisfied || violated != tc.violated || cost != tc.cost || status.Code() != tc.code {
				t.Fatalf("want satisfied=%d violated=%d cost=%d filter=%v", tc.satisfied, tc.violated, tc.cost, tc.code)
			}
		})
	}
}

func TestNetworkOverheadMultipleDependencies(t *testing.T) {
	// A depends on B and C. Neither external limit should be applied to A1.
	group := GetAppGroupCRBasic()
	a := &group.Spec.Workloads[0]
	a.Dependencies[0].MaxNetworkCost = 1
	a.Dependencies = append(a.Dependencies, ag.DependenciesInfo{
		Workload: group.Spec.Workloads[2].Workload, MaxNetworkCost: 1,
	})
	pod := dependencyTestPod("p1", "incoming", "")
	_, state, _ := runDependencyScoring(t, true, true, group, dependencyTestTopology(), pod, dependencyTestPod("p1", "a1", "n2"))
	data, err := getPreFilterState(state)
	if err != nil {
		t.Fatal(err)
	}
	sat, vio, cost := data.satisfiedMap["n1"], data.violatedMap["n1"], data.finalCostMap["n1"]
	if sat != 1 || vio != 0 || cost != 10 {
		t.Fatalf("expected A1 exactly once under its own limit, got satisfied=%d violated=%d cost=%d", sat, vio, cost)
	}
}

func TestNetworkOverheadSelfDependencyLimit(t *testing.T) {
	pod := dependencyTestPod("p3", "incoming", "")
	for _, tc := range []struct {
		name, candidate, host                    string
		configured                               *int64
		wantLimit, linkCost, satisfied, violated int64
		code                                     fwk.Code
	}{
		{"at-limit", "n1", "n4", nil, 20, 20, 1, 0, fwk.Success},
		{"over-limit", "n2", "n4", nil, 20, 21, 0, 1, fwk.Unschedulable},
		{"custom-at-limit", "n1", "n3", ptr.To[int64](6), 6, 6, 1, 0, fwk.Success},
		{"custom-over-limit", "n1", "n3", ptr.To[int64](5), 5, 6, 0, 1, fwk.Unschedulable},
		{"second-link-at-limit", "n2", "n3", ptr.To[int64](2), 2, 2, 1, 0, fwk.Success},
		{"explicit-zero-over-limit", "n2", "n3", ptr.To[int64](0), 0, 2, 0, 1, fwk.Unschedulable},
		{"explicit-zero-at-limit", "n1", "n2", ptr.To[int64](0), 0, 0, 1, 0, fwk.Success},
		{"maximum", "n1", "n2", ptr.To[int64](10000), 10000, 10000, 1, 0, fwk.Success},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := dependencyTestPod("p3", "peer", tc.host)
			ms := dependencyLatencies()
			// Only the two synthetic boundary cases change a link. Rebuild
			// both the cost and the mean from the modified row.
			if tc.linkCost == 0 || tc.linkCost == MaxCost {
				ms[0][1] = tc.linkCost
			}
			topology := topologyFromLatency(ms)
			pl, state, nodes := runDependencyScoringWithLimit(t, true, true, tc.configured, GetAppGroupCRBasic(), topology, pod, peer)
			data, err := getPreFilterState(state)
			if err != nil {
				t.Fatal(err)
			}
			if len(data.dependencyList) != 1 || data.dependencyList[0].MaxNetworkCost != tc.wantLimit {
				t.Fatalf("unexpected automatic dependency: %v", data.dependencyList)
			}
			status := pl.Filter(context.Background(), state, pod, nodes.nodeInfoMap[tc.candidate])
			t.Logf("M1 %s -> %s limit=%d link=%d satisfied=%d violated=%d raw=%d filter=%v", tc.candidate, tc.host,
				data.dependencyList[0].MaxNetworkCost, tc.linkCost, data.satisfiedMap[tc.candidate], data.violatedMap[tc.candidate], data.finalCostMap[tc.candidate], status.Code())
			if data.satisfiedMap[tc.candidate] != tc.satisfied || data.violatedMap[tc.candidate] != tc.violated ||
				data.finalCostMap[tc.candidate] != tc.linkCost || status.Code() != tc.code {
				t.Fatalf("cost %d: satisfied=%d violated=%d cost=%d filter=%v", tc.linkCost,
					data.satisfiedMap[tc.candidate], data.violatedMap[tc.candidate], data.finalCostMap[tc.candidate], status.Code())
			}
		})
	}
}

func TestNetworkOverheadColdStartPreservesStatistics(t *testing.T) {
	group := GetAppGroupCRBasic()
	pod := dependencyTestPod("p1", "incoming", "")
	// Cold start must still enforce the PR's zone statistics.
	group.Status.AppGroupStatistics.AvgCost = 4
	topology := dependencyTestTopology()
	topology.Spec.Weights[0].TopologyList[0].OriginList[1].OriginIntraStatistics.AvgCost = 5
	pl, state, nodes := runDependencyScoring(t, false, true, group, topology, pod)
	if s := pl.Filter(context.Background(), state, pod, nodes.nodeInfoMap["n2"]); s.Code() != fwk.Unschedulable {
		t.Fatalf("zone violation ignored: %v", s)
	}
	if s := pl.Filter(context.Background(), state, pod, nodes.nodeInfoMap["n1"]); !s.IsSuccess() {
		t.Fatal(s)
	}
}

func TestNetworkOverheadExplicitSelfAndMissingCosts(t *testing.T) {
	group := GetAppGroupCRBasic()
	pod := dependencyTestPod("p3", "incoming", "")
	w := group.Spec.Workloads[2].Workload
	group.Spec.Workloads[2].Dependencies = ag.DependenciesList{{Workload: w, MaxNetworkCost: 4}}
	// Disabling implicit peers must not suppress an explicit self-dependency.
	for _, intra := range []bool{false, true} {
		pl, state, nodes := runDependencyScoringWithLimit(t, intra, true, ptr.To[int64](50), group, dependencyTestTopology(), pod, dependencyTestPod("p3", "peer", "n2"))
		data, err := getPreFilterState(state)
		if err != nil {
			t.Fatal(err)
		}
		if len(data.dependencyList) != 1 || data.dependencyList[0].MaxNetworkCost != 4 ||
			data.violatedMap["n1"] != 1 || data.satisfiedMap["n1"] != 0 || data.finalCostMap["n1"] != 10 {
			t.Fatalf("intra=%t: expected one explicit self-dependency with limit 4 and cost 10", intra)
		}
		if s := pl.Filter(context.Background(), state, pod, nodes.nodeInfoMap["n1"]); s.Code() != fwk.Unschedulable {
			t.Fatalf("intra=%t: expected the explicit limit to reject n1, got %v", intra, s)
		}
	}
	empty := dependencyTestTopology()
	empty.Spec.Weights = nil
	empty.Status.NodeAverageLatency = nil
	pl, state, nodes := runDependencyScoring(t, true, true, group, empty, pod)
	if cost, s := pl.Score(context.Background(), state, pod, nodes.nodeInfoMap["n1"]); !s.IsSuccess() || cost != 0 {
		t.Fatalf("missing weights and latency status: %d %v", cost, s)
	}
}

func TestNetworkOverheadNodeAverageLatency(t *testing.T) {
	type measurements = map[string]nt.NodeLatency
	type scores = [scoringCandidateCount]int64
	measured := func(us int64) nt.NodeLatency {
		return nt.NodeLatency{AverageMicroseconds: us, MeasuredPeers: 3}
	}
	// Inject incomplete or inconsistent controller status only in these edge cases.
	// A measured zero must remain distinguishable from a missing entry.
	partial := dependencyTestTopology().Status.NodeAverageLatency
	delete(partial, "n2")
	reversed := measurements{"n1": measured(0), "n2": measured(8000), "n3": measured(2000)}
	for _, tc := range []struct {
		name      string
		latencies measurements
		noWeights bool
		want      scores
	}{
		{"weights-without-status", nil, false, scores{}},
		{"status-without-weights", reversed, true, scores{100, 0, 75}},
		{"status-overrides-zone-ranking", reversed, false, scores{100, 0, 75}},
		{"partial-status", partial, false, scores{0, 0, 100}},
		{"single-known-zero", measurements{"n2": measured(0)}, false, scores{0, 100, 0}},
		{"invalid-peer-counts", measurements{
			"n1": {AverageMicroseconds: 1, MeasuredPeers: 0},
			"n2": {AverageMicroseconds: 2, MeasuredPeers: -1},
			"n3": measured(2500),
		}, false, scores{0, 0, 100}},
		{"negative-latency", measurements{"n1": measured(900), "n2": measured(-1), "n3": measured(1000)}, false, scores{100, 0, 0}},
		{"no-matching-nodes", measurements{"removed": measured(100)}, false, scores{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			topology := dependencyTestTopology()
			topology.Status.NodeAverageLatency = tc.latencies
			if tc.noWeights {
				topology.Spec.Weights = nil
			}
			pod := dependencyTestPod("p3", "incoming", "")
			pl, state, snapshot := runDependencyScoring(t, false, true, GetAppGroupCRBasic(), topology, pod)
			var list fwk.NodeScoreList
			for _, node := range snapshot.nodes[:scoringCandidateCount] {
				info := snapshot.nodeInfoMap[node.Name]
				if s := pl.Filter(ctx, state, pod, info); !s.IsSuccess() {
					t.Fatal(node.Name, s)
				}
				cost, s := pl.Score(ctx, state, pod, info)
				if !s.IsSuccess() {
					t.Fatal(node.Name, s)
				}
				if m, ok := tc.latencies[node.Name]; ok && m.MeasuredPeers > 0 && m.AverageMicroseconds >= 0 && cost != m.AverageMicroseconds {
					t.Fatalf("%s: got cost %d, want %d microseconds", node.Name, cost, m.AverageMicroseconds)
				}
				list = append(list, fwk.NodeScore{Name: node.Name, Score: cost})
			}
			if s := pl.NormalizeScore(ctx, state, pod, list); !s.IsSuccess() {
				t.Fatal(s)
			}
			got := scores{list[0].Score, list[1].Score, list[2].Score}
			if got != tc.want {
				t.Fatalf("normalized scores %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNetworkOverheadIndependentSwitches(t *testing.T) {
	// Schedule A2. A explicitly depends on B, but only A1 is assigned (n3).
	// The nearest replica is on n3. The lowest mean latency is on n2.
	type scores = [scoringCandidateCount]int64
	for _, tc := range []struct {
		name            string
		m1, m2          bool
		deps            int
		satisfied       int64
		raw, normalized scores
	}{
		{"off", false, false, 1, 0, scores{}, scores{}},
		{"M1-only", true, false, 2, 1, scores{6, 2, 0}, scores{0, 67, 100}},
		{"M2-only", false, true, 1, 0, scores{12000, 8000, 9000}, scores{0, 100, 75}},
		{"both", true, true, 2, 1, scores{6, 2, 0}, scores{0, 67, 100}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := dependencyTestPod("p1", "a2", "")
			pl, state, nodes := runDependencyScoring(t, tc.m1, tc.m2, GetAppGroupCRBasic(), dependencyTestTopology(), pod,
				dependencyTestPod("p1", "a1", "n3"))
			data, err := getPreFilterState(state)
			if err != nil {
				t.Fatal(err)
			}
			if len(data.dependencyList) != tc.deps || len(data.scheduledList) != 1 ||
				hasDependency(data.dependencyList, "p1") != tc.m1 {
				t.Fatalf("unexpected dependencies or assignments: %v %v", data.dependencyList, data.scheduledList)
			}
			var raw, normalized scores
			var list fwk.NodeScoreList
			for i, n := range nodes.nodes[:scoringCandidateCount] {
				info := nodes.nodeInfoMap[n.Name]
				if status := pl.Filter(context.Background(), state, pod, info); !status.IsSuccess() ||
					data.satisfiedMap[n.Name] != tc.satisfied || data.violatedMap[n.Name] != 0 {
					t.Fatalf("%s: satisfied=%d violated=%d filter=%v", n.Name, data.satisfiedMap[n.Name], data.violatedMap[n.Name], status)
				}
				cost, status := pl.Score(context.Background(), state, pod, info)
				if !status.IsSuccess() {
					t.Fatal(status)
				}
				raw[i] = cost
				list = append(list, fwk.NodeScore{Name: n.Name, Score: cost})
			}
			if status := pl.NormalizeScore(context.Background(), state, pod, list); !status.IsSuccess() {
				t.Fatal(status)
			}
			for i, n := range list {
				normalized[i] = n.Score
			}
			t.Logf("A2, only A1@n3: M1=%t M2=%t deps=%d satisfied=%d violated=0 raw=%v normalized=%v",
				tc.m1, tc.m2, len(data.dependencyList), data.satisfiedMap["n1"], raw, normalized)
			if raw != tc.raw || normalized != tc.normalized {
				t.Fatalf("want raw=%v normalized=%v", tc.raw, tc.normalized)
			}
		})
	}
}

func TestNetworkOverheadM1WithoutColdStart(t *testing.T) {
	// With M2 off, an unrelated assigned Pod follows the upstream zero-cost path.
	pod := dependencyTestPod("p1", "incoming", "")
	_, state, _ := runDependencyScoring(t, true, false, GetAppGroupCRBasic(), dependencyTestTopology(), pod,
		dependencyTestPod("p3", "c1", "n3"))
	data, err := getPreFilterState(state)
	if err != nil {
		t.Fatal(err)
	}
	if data.scoreEqually || len(data.finalCostMap) != 4 {
		t.Fatalf("M1 should use the normal cost loop: equal=%t costs=%v", data.scoreEqually, data.finalCostMap)
	}
	for name, cost := range data.finalCostMap {
		if cost != 0 {
			t.Fatalf("unrelated pod affected %s: cost=%d", name, cost)
		}
	}
}

func TestNetworkOverheadM2Registration(t *testing.T) {
	for _, tc := range []struct {
		name, selector string
		index          int
		raw            int64
	}{
		{"registered-no-dependencies", "p3", 2, 12000},
		{"unknown", "unlisted", -1, 0},
		{"missing-selector", "", -1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := GetAppGroupCRBasic()
			pod := dependencyTestPod(tc.selector, "incoming", "")
			deps, index := networkawareutil.GetDependencyListAndWorkloadIndex(pod, group)
			if index != tc.index || deps != nil || networkawareutil.GetDependencyList(pod, group) != nil {
				t.Fatalf("index=%d deps=%v, expected index=%d and nil dependencies", index, deps, tc.index)
			}
			pl, state, nodes := runDependencyScoring(t, false, true, group, dependencyTestTopology(), pod)
			raw, status := pl.Score(context.Background(), state, pod, nodes.nodeInfoMap["n1"])
			if !status.IsSuccess() || raw != tc.raw {
				t.Fatalf("M2-only: got %d, want %d, status=%v", raw, tc.raw, status)
			}
		})
	}
}

func TestNetworkOverheadM2ExcludesIncomingPod(t *testing.T) {
	group := GetAppGroupCRBasic()
	w := &group.Spec.Workloads[2]
	w.Dependencies = ag.DependenciesList{{Workload: w.Workload, MaxNetworkCost: 4}}
	pod := dependencyTestPod("p3", "incoming", "")
	pod.UID = "incoming-uid"
	byName := dependencyTestPod("p3", "incoming", "n2")
	byUID := dependencyTestPod("p3", "old-name", "n2")
	byUID.UID = pod.UID
	pl, state, nodes := runDependencyScoring(t, false, true, group, dependencyTestTopology(), pod, byName, byUID)
	data, err := getPreFilterState(state)
	if err != nil {
		t.Fatal(err)
	}
	raw, status := pl.Score(context.Background(), state, pod, nodes.nodeInfoMap["n1"])
	if len(data.scheduledList) != 0 || !status.IsSuccess() || raw != 12000 {
		t.Fatalf("incoming Pod suppressed cold start: assigned=%v raw=%d status=%v", data.scheduledList, raw, status)
	}
}

func TestNetworkOverheadDependencyListCompatibility(t *testing.T) {
	group := GetAppGroupCRBasic()
	pod := dependencyTestPod("p1", "incoming", "")
	// Even if the selector is repeated, preserve all declared dependencies in order.
	group.Spec.Workloads[1].Workload.Selector = "p1"
	deps, index := networkawareutil.GetDependencyListAndWorkloadIndex(pod, group)
	legacy := networkawareutil.GetDependencyList(pod, group)
	if index != 0 || len(deps) != 2 || len(legacy) != 2 {
		t.Fatalf("index=%d deps=%v legacy=%v", index, deps, legacy)
	}
	for i, want := range []string{"p2", "p3"} {
		if deps[i].Workload.Selector != want || legacy[i].Workload.Selector != want {
			t.Fatalf("dependency %d should be %s", i, want)
		}
	}
	deps[0].Workload.Selector = "changed"
	if group.Spec.Workloads[0].Dependencies[0].Workload.Selector != "p2" || legacy[0].Workload.Selector != "p2" {
		t.Fatal("the cycle dependency list aliases its source")
	}
}

func TestNetworkOverheadIntraLimitValidation(t *testing.T) {
	for _, limit := range []int64{-1, 0, 20, 10000, 10001} {
		args := &pluginconfig.NetworkOverheadArgs{IntraDeploymentMaxNetworkCost: ptr.To(limit)}
		_, err := getArgs(args)
		if wantError := limit < 0 || limit > 10000; (err != nil) != wantError {
			t.Fatalf("limit=%d, expected error=%t, got %v", limit, wantError, err)
		}
	}
}

func TestNetworkOverheadLimitDoesNotEnableM1(t *testing.T) {
	pod := dependencyTestPod("p3", "incoming", "")
	peer := dependencyTestPod("p3", "peer", "n2")
	_, state, _ := runDependencyScoringWithLimit(t, false, true, ptr.To[int64](4), GetAppGroupCRBasic(), dependencyTestTopology(), pod, peer)
	data, err := getPreFilterState(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(data.dependencyList) != 0 || data.finalCostMap["n1"] != 12000 {
		t.Fatalf("configured limit changed M2-only behavior: deps=%v cost=%v", data.dependencyList, data.finalCostMap)
	}
}

// ===== END M1/M2 =====
