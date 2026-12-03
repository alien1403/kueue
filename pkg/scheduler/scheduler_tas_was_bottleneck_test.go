/*
Copyright The Kubernetes Authors.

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

package scheduler

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	kubefeatures "k8s.io/kubernetes/pkg/features"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/cache/scheduler/simulator"
	"sigs.k8s.io/kueue/pkg/cache/scheduler/was"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/scheduler/flavorassigner"
	"sigs.k8s.io/kueue/pkg/scheduler/preemption"
	preemptexpectations "sigs.k8s.io/kueue/pkg/scheduler/preemption/expectations"
	"sigs.k8s.io/kueue/pkg/util/routine"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	testingnode "sigs.k8s.io/kueue/pkg/util/testingjobs/node"
	testingpod "sigs.k8s.io/kueue/pkg/util/testingjobs/pod"
)

const (
	perfBlockLabel = "cloud.provider.com/topology-block"
	perfRackLabel  = "cloud.provider.com/topology-rack"
	perfNamespace  = "default"
	perfTopoName   = "was-perf-topology"
	perfFlavorName = "was-perf-flavor"
	perfCohortName = "was-perf-cohort"
)

// was2kScenario defines one cell of the curated 2,048-node bottleneck sweep.
// Zero-valued fields inherit the fixed 2k baseline defaults in withDefaults().
type was2kScenario struct {
	name                    string
	group                   string
	racks                   int
	nodesPerRack            int
	cpuPerNode              int
	numResources            int
	candidates              int
	podsPerWl               int
	requestedPods           int
	tasMode                 string // "required" (default), "balanced", "unconstrained"
	sliceSize               int32  // used when tasMode == "balanced"
	scope                   string // "rack" (default) or "block"
	quotaMode               string // "exact" (default), "spare", "node_bound"
	crossCycleCVs           int
	pendingHeads            int
	terminatingResidualPods int
	noCandidates            bool
}

func (s was2kScenario) withDefaults() was2kScenario {
	if s.racks <= 0 {
		s.racks = 32
	}
	if s.nodesPerRack <= 0 {
		s.nodesPerRack = 64
	}
	if s.cpuPerNode <= 0 {
		s.cpuPerNode = 64
	}
	if s.numResources <= 0 {
		s.numResources = 4
	}
	if s.candidates <= 0 {
		s.candidates = s.racks * s.nodesPerRack
	}
	if s.podsPerWl <= 0 {
		s.podsPerWl = 2
	}
	if s.requestedPods <= 0 {
		s.requestedPods = 64
	}
	if s.tasMode == "" {
		s.tasMode = "required"
	}
	if s.scope == "" {
		s.scope = "rack"
	}
	if s.quotaMode == "" {
		s.quotaMode = "exact"
	}
	if s.pendingHeads <= 0 {
		s.pendingHeads = 1
	}
	if s.tasMode == "balanced" && s.sliceSize <= 0 {
		s.sliceSize = int32(max(1, s.requestedPods/4))
	}
	return s
}

// scaledForQuick shrinks a 2,048-node scenario to a tiny cluster (e.g. 24 nodes)
// while keeping every parameter ratio valid so --quick exercises all code paths fast.
func (s was2kScenario) scaledForQuick(targetNodes int) was2kScenario {
	s = s.withDefaults()
	origNodes := s.racks * s.nodesPerRack
	if targetNodes <= 0 || targetNodes >= origNodes {
		return s
	}
	racks := min(4, max(1, targetNodes/6))
	nodesPerRack := max(2, targetNodes/racks)
	actualNodes := racks * nodesPerRack
	scale := float64(actualNodes) / float64(origNodes)

	origReqPods := s.requestedPods
	origCVs := s.crossCycleCVs

	s.racks = racks
	s.nodesPerRack = nodesPerRack
	if s.candidates == origNodes {
		s.candidates = actualNodes
	} else {
		s.candidates = max(actualNodes, int(float64(s.candidates)*scale))
		if s.candidates > 120 {
			s.candidates = 120
		}
	}
	if s.scope == "rack" {
		s.requestedPods = min(nodesPerRack, max(2, int(float64(s.requestedPods)*scale)))
	} else {
		s.requestedPods = min(actualNodes, max(2, int(float64(s.requestedPods)*scale)))
	}
	if origCVs > 0 {
		// Preserve whether CVs alone satisfy requestedPods (DeferredFit vs Preempt).
		if origCVs >= origReqPods {
			s.crossCycleCVs = min(s.candidates, max(s.requestedPods+2, int(float64(origCVs)*scale)))
		} else {
			s.crossCycleCVs = max(1, min(s.requestedPods-1, int(float64(origCVs)*scale)))
		}
	}
	if s.terminatingResidualPods > 0 {
		s.terminatingResidualPods = max(4, int(float64(s.terminatingResidualPods)*scale))
	}
	if s.pendingHeads > 4 {
		s.pendingHeads = 4
	}
	if s.tasMode == "balanced" {
		s.sliceSize = int32(max(1, s.requestedPods/2))
		for s.requestedPods%int(s.sliceSize) != 0 && s.sliceSize > 1 {
			s.sliceSize--
		}
	}
	return s
}

func curatedWAS2kScenarios() []was2kScenario {
	return []was2kScenario{
		// 0. Baseline anchor
		{
			name:  "00_Baseline_ReqRack_Exact",
			group: "0. Baseline",
		},

		// 1. Cross-cycle committed victims (Pass 1 -> Pass 2 DeferredFit vs Pass 3 Preempt)
		{
			name:          "01_CrossCycleCV_20_Preempt",
			group:         "1. Cross-Cycle CVs",
			scope:         "block",
			requestedPods: 64,
			crossCycleCVs: 20,
		},
		{
			name:          "02_CrossCycleCV_200_DeferredFit",
			group:         "1. Cross-Cycle CVs",
			scope:         "block",
			requestedPods: 64,
			crossCycleCVs: 200,
		},
		{
			name:          "03_CrossCycleCV_1000_DeferredFit",
			group:         "1. Cross-Cycle CVs",
			scope:         "block",
			requestedPods: 64,
			crossCycleCVs: 1000,
		},
		{
			name:          "04_CrossCycleCV_200_Preempt512p",
			group:         "1. Cross-Cycle CVs",
			scope:         "block",
			requestedPods: 512,
			crossCycleCVs: 200,
		},

		// 2. Requested pod count x CVs (node_bound forces Pass 1 Filter across all 2k nodes to test batching)
		{
			name:          "05_ReqPods_8_NoCV_NodeBound",
			group:         "2. ReqPods x CVs",
			scope:         "block",
			quotaMode:     "node_bound",
			requestedPods: 8,
		},
		{
			name:          "06_ReqPods_8_CV20_NodeBound",
			group:         "2. ReqPods x CVs",
			scope:         "block",
			quotaMode:     "node_bound",
			requestedPods: 8,
			crossCycleCVs: 20,
		},
		{
			name:          "07_ReqPods_200_NoCV_NodeBound",
			group:         "2. ReqPods x CVs",
			scope:         "block",
			quotaMode:     "node_bound",
			requestedPods: 200,
		},
		{
			name:          "08_ReqPods_200_CV20_NodeBound",
			group:         "2. ReqPods x CVs",
			scope:         "block",
			quotaMode:     "node_bound",
			requestedPods: 200,
			crossCycleCVs: 20,
		},
		{
			name:          "09_ReqPods_1024_NoCV_NodeBound",
			group:         "2. ReqPods x CVs",
			scope:         "block",
			quotaMode:     "node_bound",
			requestedPods: 1024,
		},
		{
			name:          "10_ReqPods_1024_CV20_NodeBound",
			group:         "2. ReqPods x CVs",
			scope:         "block",
			quotaMode:     "node_bound",
			requestedPods: 1024,
			crossCycleCVs: 20,
		},

		// 3. Multi-head in-cycle CVs & BookWorkload (cohort overlap recompute)
		{
			name:          "11_MultiHead_2CQs_Cohort",
			group:         "3. In-Cycle CVs & Booking",
			scope:         "block",
			requestedPods: 64,
			pendingHeads:  2,
		},
		{
			name:          "12_MultiHead_8CQs_Cohort",
			group:         "3. In-Cycle CVs & Booking",
			scope:         "block",
			requestedPods: 64,
			pendingHeads:  8,
		},
		{
			name:          "13_MultiHead_16CQs_Cohort",
			group:         "3. In-Cycle CVs & Booking",
			scope:         "block",
			requestedPods: 64,
			pendingHeads:  16,
		},

		// 4. Quota regimes & candidate / pod-density scaling
		{
			name:      "14_Quota_Spare_2000c",
			group:     "4. Quota & Scale",
			quotaMode: "spare",
		},
		{
			name:      "15_Quota_NodeBound_2000c",
			group:     "4. Quota & Scale",
			quotaMode: "node_bound",
		},
		{
			name:       "16_Scale_10000c_Exact",
			group:      "4. Quota & Scale",
			candidates: 10000,
			quotaMode:  "exact",
		},
		{
			name:       "17_Scale_10000c_Spare",
			group:      "4. Quota & Scale",
			candidates: 10000,
			quotaMode:  "spare",
		},
		{
			name:      "18_PodDensity_2000c_8podsPerWl",
			group:     "4. Quota & Scale",
			podsPerWl: 8,
		},

		// 5. Topology shape & PodGroup hierarchy complexity
		{
			name:         "19_Topo_4x512_ReqRack",
			group:        "5. Topology & Hierarchy",
			racks:        4,
			nodesPerRack: 512,
		},
		{
			name:    "20_Topo_32x64_Unconstrained",
			group:   "5. Topology & Hierarchy",
			tasMode: "unconstrained",
			scope:   "block",
		},
		{
			name:      "21_Topo_32x64_Balanced_Sliced",
			group:     "5. Topology & Hierarchy",
			tasMode:   "balanced",
			sliceSize: 16,
		},

		// 6. Edge paths (terminating residual TAS pods & SimulateEmpty fallback)
		{
			name:                    "22_TerminatingResidualPods_1000",
			group:                   "6. Edge Paths",
			scope:                   "block",
			requestedPods:           64,
			terminatingResidualPods: 1000,
		},
		{
			name:         "23_NoCandidates_SimulateEmpty",
			group:        "6. Edge Paths",
			noCandidates: true,
		},
	}
}

type was2kFixture struct {
	topology        *kueue.Topology
	flavor          *kueue.ResourceFlavor
	cqs             []kueue.ClusterQueue
	lqs             []kueue.LocalQueue
	nodes           []corev1.Node
	admittedWls     []kueue.Workload
	incomingWls     []*kueue.Workload
	terminatingPods []*corev1.Pod
}

func buildWAS2kFixture(s was2kScenario) was2kFixture {
	s = s.withDefaults()
	numNodes := s.racks * s.nodesPerRack
	totalClusterMilliCPU := int64(numNodes) * int64(s.cpuPerNode) * 1000

	// Size candidate pods so admitted workloads fill ~85% of every node, leaving
	// ~15% free per node (< 75% needed by each incoming pod).
	targetMilliCPU := totalClusterMilliCPU * 85 / 100
	podMilliCPU := max(int64(100), targetMilliCPU/int64(s.candidates*s.podsPerWl))
	nodeCapMilliCPU := int64(s.cpuPerNode) * 1000
	if maxPodMilli := nodeCapMilliCPU * 85 / 100; podMilliCPU > maxPodMilli {
		podMilliCPU = maxPodMilli
	}

	maxPodsPerNode := max(110, (s.candidates*s.podsPerWl)/numNodes+100)
	nodes := make([]corev1.Node, 0, numNodes)
	rackNodes := make([][]string, s.racks)
	nodeUsedMilli := make([][]int64, s.racks)

	for r := range s.racks {
		nodeUsedMilli[r] = make([]int64, s.nodesPerRack)
		for n := range s.nodesPerRack {
			host := fmt.Sprintf("node-%d-%d", r, n)
			rackNodes[r] = append(rackNodes[r], host)
			alloc := corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse(strconv.Itoa(s.cpuPerNode)),
				corev1.ResourceMemory: resource.MustParse("512Gi"),
				corev1.ResourcePods:   resource.MustParse(strconv.Itoa(maxPodsPerNode)),
			}
			for resIdx := 2; resIdx < s.numResources; resIdx++ {
				alloc[corev1.ResourceName(fmt.Sprintf("example.com/res-%d", resIdx))] = resource.MustParse("100")
			}
			nodes = append(nodes, *testingnode.MakeNode(host).
				Label(perfBlockLabel, "block-0").
				Label(perfRackLabel, fmt.Sprintf("rack-%d", r)).
				Label(corev1.LabelHostname, host).
				Label("tas-node", "true").
				StatusAllocatable(alloc).
				Ready().
				Obj())
		}
	}

	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	admittedWls := make([]kueue.Workload, 0, s.candidates)
	var totalAdmittedMilliCPU int64

	// Place all pods of each candidate workload onto one node (round-robin across
	// racks and nodes) so every node reaches ~85% utilization and marking K
	// workloads as crossCycleCVs cleanly frees K full nodes when candidates == numNodes.
	for i := range s.candidates {
		r := i % s.racks
		nIdx := (i / s.racks) % s.nodesPerRack
		hostCounts := make(map[string]int32)
		placed := 0
		if nodeUsedMilli[r][nIdx]+int64(s.podsPerWl)*podMilliCPU <= nodeCapMilliCPU {
			nodeUsedMilli[r][nIdx] += int64(s.podsPerWl) * podMilliCPU
			hostCounts[rackNodes[r][nIdx]] = int32(s.podsPerWl)
			placed = s.podsPerWl
		} else {
			for p := 0; p < s.podsPerWl; p++ {
				for attempt := 0; attempt < s.nodesPerRack; attempt++ {
					candNode := (nIdx + p + attempt) % s.nodesPerRack
					if nodeUsedMilli[r][candNode]+podMilliCPU <= nodeCapMilliCPU {
						nodeUsedMilli[r][candNode] += podMilliCPU
						hostCounts[rackNodes[r][candNode]]++
						placed++
						break
					}
				}
			}
		}
		if placed == 0 {
			continue
		}

		wlMilliCPU := int64(placed) * podMilliCPU
		totalAdmittedMilliCPU += wlMilliCPU
		podCPUStr := fmt.Sprintf("%dm", podMilliCPU)
		wlCPUStr := fmt.Sprintf("%dm", wlMilliCPU)

		ta := utiltestingapi.MakeTopologyAssignment([]string{corev1.LabelHostname})
		for _, host := range slices.Sorted(func(yield func(string) bool) {
			for h := range hostCounts {
				if !yield(h) {
					return
				}
			}
		}) {
			ta.Domain(utiltestingapi.MakeTopologyDomainAssignment([]string{host}, hostCounts[host]).Obj())
		}

		ps := utiltestingapi.MakePodSet("main", placed).
			Request(corev1.ResourceCPU, podCPUStr).
			Request(corev1.ResourceMemory, "1Gi").
			RequiredTopologyRequest(perfRackLabel)
		psa := utiltestingapi.MakePodSetAssignment("main").
			Assignment(corev1.ResourceCPU, perfFlavorName, wlCPUStr).
			Assignment(corev1.ResourceMemory, perfFlavorName, fmt.Sprintf("%dGi", placed)).
			Count(int32(placed)).
			TopologyAssignment(ta.Obj())
		for resIdx := 2; resIdx < s.numResources; resIdx++ {
			resName := corev1.ResourceName(fmt.Sprintf("example.com/res-%d", resIdx))
			ps.Request(resName, "1")
			psa.Assignment(resName, perfFlavorName, strconv.Itoa(placed))
		}

		admitTime := baseTime.Add(time.Duration(1000+i) * time.Millisecond)
		name := fmt.Sprintf("cand-wl-%05d", i)
		ownerCQ := fmt.Sprintf("cq-%d", i%s.pendingHeads)
		wl := utiltestingapi.MakeWorkload(name, perfNamespace).
			UID(k8stypes.UID(name)).
			Queue(kueue.LocalQueueName(ownerCQ)).
			Priority(50).
			PodSets(*ps.Obj()).
			ReserveQuotaAt(utiltestingapi.MakeAdmission(kueue.ClusterQueueReference(ownerCQ)).PodSets(psa.Obj()).Obj(), admitTime).
			AdmittedAt(true, admitTime).
			Obj()
		admittedWls = append(admittedWls, *wl)
	}

	// Mark the first crossCycleCVs admitted workloads as evicted by preemption.
	for i := 0; i < s.crossCycleCVs && i < len(admittedWls); i++ {
		admittedWls[i].Status.Conditions = append(admittedWls[i].Status.Conditions, metav1.Condition{
			Type:               kueue.WorkloadEvicted,
			Status:             metav1.ConditionTrue,
			Reason:             kueue.WorkloadEvictedByPreemption,
			LastTransitionTime: metav1.NewTime(baseTime),
		})
	}

	// Optional terminating residual TAS pods (no workload holding quota covers them).
	var terminatingPods []*corev1.Pod
	if s.terminatingResidualPods > 0 {
		delTime := metav1.NewTime(baseTime)
		for i := range s.terminatingResidualPods {
			host := nodes[i%len(nodes)].Name
			podName := fmt.Sprintf("residual-term-pod-%05d", i)
			p := testingpod.MakePod(podName, perfNamespace).
				UID(podName + "-uid").
				NodeName(host).
				Request(corev1.ResourceCPU, "1").
				Annotation(kueue.WorkloadAnnotation, fmt.Sprintf("released-wl-%05d", i)).
				StatusPhase(corev1.PodRunning).
				Obj()
			p.DeletionTimestamp = &delTime
			terminatingPods = append(terminatingPods, p)
		}
	}

	// Each incoming pod requests 75% of a node's CPU so no ~85%-full node can fit
	// it without either a committed victim leaving or a new preemption.
	reqPodMilliCPU := nodeCapMilliCPU * 75 / 100
	reqWlMilliCPU := int64(s.requestedPods) * reqPodMilliCPU
	reqPodCPUStr := fmt.Sprintf("%dm", reqPodMilliCPU)

	targetLevel := perfRackLabel
	if s.scope == "block" {
		targetLevel = perfBlockLabel
	}
	psReq := utiltestingapi.MakePodSet("main", s.requestedPods).
		Request(corev1.ResourceCPU, reqPodCPUStr).
		Request(corev1.ResourceMemory, "1Gi")
	switch s.tasMode {
	case "unconstrained":
		psReq.UnconstrainedTopologyRequest()
	case "balanced":
		psReq.SliceRequiredTopologyRequest(targetLevel).SliceSizeTopologyRequest(s.sliceSize)
	default:
		psReq.RequiredTopologyRequest(targetLevel)
	}
	for resIdx := 2; resIdx < s.numResources; resIdx++ {
		psReq.Request(corev1.ResourceName(fmt.Sprintf("example.com/res-%d", resIdx)), "1")
	}

	incomingPriority := int32(200)
	if s.noCandidates {
		incomingPriority = 10 // lower than admitted priority 50 -> 0 preemption candidates -> SimulateEmpty
	}
	incomingWls := make([]*kueue.Workload, s.pendingHeads)
	for i := range s.pendingHeads {
		qName := fmt.Sprintf("cq-%d", i)
		name := fmt.Sprintf("incoming-wl-%d", i)
		incomingWls[i] = utiltestingapi.MakeWorkload(name, perfNamespace).
			UID(k8stypes.UID(name)).
			Queue(kueue.LocalQueueName(qName)).
			Priority(incomingPriority + int32(s.pendingHeads-i)).
			PodSets(*psReq.Obj()).
			Obj()
	}

	// Compute total cluster quota for the requested quota regime.
	baseQuotaMilli := max(totalAdmittedMilliCPU, reqWlMilliCPU)
	var totalQuotaMilli int64
	switch s.quotaMode {
	case "spare":
		// 50% of incoming workload fits in free quota so PreemptionFilter passes
		// during reprieval for ~half the victims, exercising reprieveVictim.
		totalQuotaMilli = baseQuotaMilli + reqWlMilliCPU/2
	case "node_bound":
		// Plenty of CQ quota so admission enters Fit -> fails node placement -> Preempt.
		totalQuotaMilli = totalAdmittedMilliCPU + reqWlMilliCPU*int64(s.pendingHeads+1)
	default: // "exact"
		totalQuotaMilli = baseQuotaMilli
	}

	cqs := make([]kueue.ClusterQueue, s.pendingHeads)
	lqs := make([]kueue.LocalQueue, s.pendingHeads)
	perCQQuotaMilli := max(reqWlMilliCPU, totalQuotaMilli/int64(s.pendingHeads))
	for i := range s.pendingHeads {
		qName := fmt.Sprintf("cq-%d", i)
		fq := utiltestingapi.MakeFlavorQuotas(perfFlavorName).
			Resource(corev1.ResourceCPU, fmt.Sprintf("%dm", perCQQuotaMilli)).
			Resource(corev1.ResourceMemory, "10000000Gi")
		for resIdx := 2; resIdx < s.numResources; resIdx++ {
			fq.Resource(corev1.ResourceName(fmt.Sprintf("example.com/res-%d", resIdx)), "1000000")
		}
		cqBuilder := utiltestingapi.MakeClusterQueue(qName).
			Preemption(kueue.ClusterQueuePreemption{
				WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
				ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			}).
			ResourceGroup(*fq.Obj())
		if s.pendingHeads > 1 {
			cqBuilder.Cohort(perfCohortName)
		}
		cqs[i] = *cqBuilder.Obj()
		lqs[i] = *utiltestingapi.MakeLocalQueue(qName, perfNamespace).
			ClusterQueue(qName).
			Obj()
	}

	topology := utiltestingapi.MakeTopology(perfTopoName).
		Levels(perfBlockLabel, perfRackLabel, corev1.LabelHostname).
		Obj()
	flavor := utiltestingapi.MakeResourceFlavor(perfFlavorName).
		NodeLabel("tas-node", "true").
		TopologyName(perfTopoName).
		Obj()

	return was2kFixture{
		topology:        topology,
		flavor:          flavor,
		cqs:             cqs,
		lqs:             lqs,
		nodes:           nodes,
		admittedWls:     admittedWls,
		incomingWls:     incomingWls,
		terminatingPods: terminatingPods,
	}
}

type cycleMetrics struct {
	snapDur      time.Duration
	cvSetupDur   time.Duration
	nomDur       time.Duration
	processDur   time.Duration
	totalDur     time.Duration
	allocMB      float64
	allocs       uint64
	numGC        uint32
	victims      int
	deferredFits int
	noCandidates int
	skipped      int
	noFits       int
}

func setBaseWASPerfGates(tb testing.TB) {
	tb.Helper()
	features.SetFeatureGateDuringTest(tb, features.TASBalancedPlacement, true)
	features.SetFeatureGateDuringTest(tb, features.TASResidualPodAccounting, true)
	features.SetFeatureGateDuringTest(tb, features.RecomputeAssignmentUponPreemptionTargetsOverlap, true)
	features.SetFeatureGateDuringTest(tb, features.TASRecomputeAssignmentWithinSchedulingCycle, true)
	// Upstream k8s gates are only exercised when SchedulerLibraryDeepIntegration is enabled;
	// setting them once avoids repeating noisy GA gate restore warnings on every subtest.
	features.SetFeatureGateDuringTest(tb, kubefeatures.GenericWorkload, true)
	features.SetFeatureGateDuringTest(tb, kubefeatures.TopologyAwareWorkloadScheduling, true)
	features.SetFeatureGateDuringTest(tb, kubefeatures.CompositePodGroup, true)
}

func setDeepWASGate(tb testing.TB, deepWAS bool) {
	tb.Helper()
	if deepWAS {
		features.SetFeatureGateDuringTest(tb, features.SchedulerLibraryIntegration, true)
		features.SetFeatureGateDuringTest(tb, features.SchedulerLibraryDeepIntegration, true)
	} else {
		features.SetFeatureGateDuringTest(tb, features.SchedulerLibraryDeepIntegration, false)
		features.SetFeatureGateDuringTest(tb, features.SchedulerLibraryIntegration, false)
	}
}

func setupWASPerfScheduler(
	tb testing.TB,
	ctx context.Context,
	fix *was2kFixture,
	deepWAS bool,
	sharedFactory simulator.Factory,
) (*Scheduler, *sync.WaitGroup) {
	tb.Helper()
	log := logr.Discard()

	objs := make([]client.Object, 0, len(fix.nodes)+2)
	objs = append(objs, utiltesting.MakeNamespaceWrapper(perfNamespace).Obj(), fix.topology)
	for i := range fix.nodes {
		objs = append(objs, &fix.nodes[i])
	}

	cl := utiltesting.NewClientBuilder(kueue.AddToScheme, corev1.AddToScheme).
		WithObjects(objs...).
		WithLists(
			&kueue.WorkloadList{Items: fix.admittedWls},
			&kueue.LocalQueueList{Items: fix.lqs},
			&kueue.ClusterQueueList{Items: fix.cqs},
		).
		WithStatusSubresource(&kueue.Workload{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(ctx context.Context, cl client.Client, subResourceName string, applyConf k8sruntime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
				return nil
			},
		}).
		Build()

	var cacheOpts []schdcache.Option
	if deepWAS {
		if sharedFactory != nil {
			cacheOpts = append(cacheOpts, schdcache.WithSimulatorFactory(sharedFactory))
		} else {
			sf, err := was.NewWASSimulatorFactory(klog.NewContext(ctx, logr.Discard()), nil)
			if err != nil {
				tb.Fatalf("NewWASSimulatorFactory: %v", err)
			}
			cacheOpts = append(cacheOpts, schdcache.WithSimulatorFactory(sf))
		}
	}

	cqCache := schdcache.New(cl, cacheOpts...)
	expStore := preemptexpectations.New()
	qManager := qcache.NewManagerForUnitTests(cl, cqCache, qcache.WithPreemptionExpectations(expStore))

	cqCache.AddOrUpdateTopology(log, fix.topology)
	cqCache.AddOrUpdateResourceFlavor(log, fix.flavor)
	for i := range fix.cqs {
		if err := cqCache.AddClusterQueue(ctx, &fix.cqs[i]); err != nil {
			tb.Fatalf("AddClusterQueue(%s): %v", fix.cqs[i].Name, err)
		}
		if err := qManager.AddClusterQueue(ctx, &fix.cqs[i]); err != nil {
			tb.Fatalf("qManager.AddClusterQueue(%s): %v", fix.cqs[i].Name, err)
		}
		if err := qManager.AddLocalQueue(ctx, &fix.lqs[i]); err != nil {
			tb.Fatalf("qManager.AddLocalQueue(%s): %v", fix.lqs[i].Name, err)
		}
	}
	for i := range fix.nodes {
		cqCache.TASCache().SyncNode(&fix.nodes[i])
	}
	for i := range fix.admittedWls {
		if !cqCache.AddOrUpdateWorkload(ctx, log, &fix.admittedWls[i]) {
			tb.Fatalf("AddOrUpdateWorkload(%s) failed", fix.admittedWls[i].Name)
		}
	}
	for _, pod := range fix.terminatingPods {
		cqCache.TrackPod(ctx, pod)
		cqCache.TASCache().UpdateTASPodUsage(pod, log)
	}
	for _, wl := range fix.incomingWls {
		if err := qManager.AddOrUpdateWorkload(ctx, log, wl.DeepCopy()); err != nil {
			tb.Fatalf("qManager.AddOrUpdateWorkload(%s): %v", wl.Name, err)
		}
	}

	recorder := &utiltesting.EventRecorder{}
	sched := New(qManager, cqCache, cl, recorder, WithPreemptionExpectations(expStore))
	var wg sync.WaitGroup
	sched.setAdmissionRoutineWrapper(routine.NewWrapper(
		func() { wg.Add(1) },
		func() { wg.Done() },
	))
	return sched, &wg
}

// runMeasuredCycle runs one scheduling cycle with per-phase timing and memory stats.
// For DeepWAS it warms up the virtual pod cache once before starting the timer.
func runMeasuredCycle(tb testing.TB, fix *was2kFixture, deepWAS bool, cpuProfPath, memProfPath string) cycleMetrics {
	tb.Helper()
	setDeepWASGate(tb, deepWAS)
	ctx := ctrl.LoggerInto(tb.Context(), logr.Discard())
	sched, wg := setupWASPerfScheduler(tb, ctx, fix, deepWAS, nil)

	if deepWAS {
		// Warm up virtual pod cache so measurements reflect steady-state cycles.
		if _, err := sched.cache.Snapshot(ctx); err != nil {
			tb.Fatalf("warmup Snapshot: %v", err)
		}
	}

	heads := sched.queues.Heads(ctx)
	if len(heads) != len(fix.incomingWls) {
		tb.Fatalf("got %d heads, want %d", len(heads), len(fix.incomingWls))
	}

	runtime.GC()
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)

	var cpuFile *os.File
	if cpuProfPath != "" {
		var err error
		cpuFile, err = os.Create(cpuProfPath)
		if err != nil {
			tb.Fatalf("create cpuprofile %s: %v", cpuProfPath, err)
		}
		if err := pprof.StartCPUProfile(cpuFile); err != nil {
			_ = cpuFile.Close()
			tb.Fatalf("StartCPUProfile: %v", err)
		}
	}

	tSnap := time.Now()
	snapshot, err := sched.cache.Snapshot(ctx)
	snapDur := time.Since(tSnap)
	if err != nil {
		if cpuFile != nil {
			pprof.StopCPUProfile()
			_ = cpuFile.Close()
		}
		tb.Fatalf("Snapshot: %v", err)
	}

	tCV := time.Now()
	if deepWAS {
		snapshot.AddCommittedVictims(ctx, sched.committedVictimsOfEarlierCycles(snapshot)...)
		snapshot.AddTerminatingPodsAsCommittedVictims(ctx)
	}
	cvSetupDur := time.Since(tCV)

	tNom := time.Now()
	entries, inadmissible := sched.nominate(ctx, heads, snapshot)
	nomDur := time.Since(tNom)

	tProc := time.Now()
	iterator := makeIterator(ctx, entries, sched.workloadOrdering, false)
	preemptedWorkloads := make(preemption.PreemptedWorkloads)
	skippedPreemptions := make(map[kueue.ClusterQueueReference]int)
	for iterator.hasNext() {
		e := iterator.pop()
		sched.processEntry(ctx, e, snapshot, preemptedWorkloads, skippedPreemptions)
	}
	processDur := time.Since(tProc)

	if cpuFile != nil {
		pprof.StopCPUProfile()
		_ = cpuFile.Close()
	}
	runtime.ReadMemStats(&mAfter)
	if memProfPath != "" {
		if f, err := os.Create(memProfPath); err == nil {
			_ = pprof.WriteHeapProfile(f)
			_ = f.Close()
		}
	}
	wg.Wait()

	deferredFits := 0
	noCandidates := 0
	skippedCount := 0
	noFits := len(inadmissible)
	for i := range entries {
		if entries[i].status == skipped {
			skippedCount++
			continue
		}
		switch entries[i].assignment.RepresentativeMode() {
		case flavorassigner.DeferredFit:
			deferredFits++
		case flavorassigner.NoFit:
			noFits++
		case flavorassigner.Preempt:
			if len(entries[i].preemptionTargets) == 0 {
				noCandidates++
			}
		}
	}

	return cycleMetrics{
		snapDur:      snapDur,
		cvSetupDur:   cvSetupDur,
		nomDur:       nomDur,
		processDur:   processDur,
		totalDur:     snapDur + cvSetupDur + nomDur + processDur,
		allocMB:      float64(mAfter.TotalAlloc-mBefore.TotalAlloc) / (1024 * 1024),
		allocs:       mAfter.Mallocs - mBefore.Mallocs,
		numGC:        mAfter.NumGC - mBefore.NumGC,
		victims:      len(preemptedWorkloads),
		deferredFits: deferredFits,
		noCandidates: noCandidates,
		skipped:      skippedCount,
		noFits:       noFits,
	}
}

func medianMetrics(runs []cycleMetrics) cycleMetrics {
	slices.SortFunc(runs, func(a, b cycleMetrics) int {
		if a.totalDur < b.totalDur {
			return -1
		}
		if a.totalDur > b.totalDur {
			return 1
		}
		return 0
	})
	return runs[len(runs)/2]
}

func formatOutcome(m cycleMetrics) string {
	var parts []string
	if m.victims > 0 {
		parts = append(parts, fmt.Sprintf("Preempt(%d)", m.victims))
	}
	if m.deferredFits > 0 {
		parts = append(parts, fmt.Sprintf("DeferredFit(%d)", m.deferredFits))
	}
	if m.noCandidates > 0 {
		parts = append(parts, fmt.Sprintf("NoCand(%d)", m.noCandidates))
	}
	if m.skipped > 0 {
		parts = append(parts, fmt.Sprintf("Skip(%d)", m.skipped))
	}
	if m.noFits > 0 {
		parts = append(parts, fmt.Sprintf("NoFit(%d)", m.noFits))
	}
	if len(parts) == 0 {
		return "Fit"
	}
	return strings.Join(parts, "+")
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000.0
}

// TestWAS2kBottlenecks runs the curated 2,048-node parameter sweep comparing
// Classic TAS against DeepWAS (with committed victims PR #18828).
//
// Environment controls:
//   - PERF_NODES:      override node count (e.g. 24 for fast sanity checks; default 2048)
//   - PERF_REPEATS:    repetitions per scenario, reporting median (default 1)
//   - PERF_OUT_MD:     write streaming Markdown table to this path
//   - PERF_OUT_CSV:    write streaming CSV results to this path
//   - PERF_PPROF_DIR:  capture DeepWAS CPU & heap profiles per scenario into this directory
func TestWAS2kBottlenecks(t *testing.T) {
	setBaseWASPerfGates(t)
	targetNodes, _ := strconv.Atoi(os.Getenv("PERF_NODES"))
	repeats, _ := strconv.Atoi(os.Getenv("PERF_REPEATS"))
	if repeats <= 0 {
		repeats = 1
	}
	outMD := os.Getenv("PERF_OUT_MD")
	outCSV := os.Getenv("PERF_OUT_CSV")
	pprofDir := os.Getenv("PERF_PPROF_DIR")
	if pprofDir != "" {
		if err := os.MkdirAll(pprofDir, 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", pprofDir, err)
		}
	}

	var mdFile *os.File
	if outMD != "" {
		if err := os.MkdirAll(filepath.Dir(outMD), 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", filepath.Dir(outMD), err)
		}
		var err error
		mdFile, err = os.Create(outMD)
		if err != nil {
			t.Fatalf("create %s: %v", outMD, err)
		}
		defer mdFile.Close()
		fmt.Fprintln(mdFile, "| Group | Scenario | Mode | Snap (ms) | CVSetup (ms) | Nom (ms) | Proc+Book (ms) | Total (ms) | Slowdown | Alloc (MB) | Allocs | GC | Outcome |")
		fmt.Fprintln(mdFile, "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
	}

	var csvWriter *csv.Writer
	if outCSV != "" {
		if err := os.MkdirAll(filepath.Dir(outCSV), 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", filepath.Dir(outCSV), err)
		}
		f, err := os.Create(outCSV)
		if err != nil {
			t.Fatalf("create %s: %v", outCSV, err)
		}
		defer f.Close()
		csvWriter = csv.NewWriter(f)
		_ = csvWriter.Write([]string{
			"group", "scenario", "nodes", "candidates", "pods_per_wl", "req_pods", "tas_mode", "quota",
			"cross_cycle_cvs", "pending_heads", "term_residual_pods",
			"classic_snap_ms", "classic_nom_ms", "classic_proc_ms", "classic_total_ms", "classic_alloc_mb", "classic_outcome",
			"deepwas_snap_ms", "deepwas_cv_ms", "deepwas_nom_ms", "deepwas_proc_ms", "deepwas_total_ms", "deepwas_alloc_mb", "deepwas_allocs", "deepwas_gc", "deepwas_outcome",
			"slowdown",
		})
		csvWriter.Flush()
	}

	for _, base := range curatedWAS2kScenarios() {
		sc := base.scaledForQuick(targetNodes)
		t.Run(sc.name, func(t *testing.T) {
			fix := buildWAS2kFixture(sc)

			classicRuns := make([]cycleMetrics, repeats)
			deepRuns := make([]cycleMetrics, repeats)
			for r := range repeats {
				classicRuns[r] = runMeasuredCycle(t, &fix, false, "", "")
				var cpuPath, memPath string
				if pprofDir != "" && r == repeats-1 {
					cpuPath = filepath.Join(pprofDir, sc.name+".cpu.prof")
					memPath = filepath.Join(pprofDir, sc.name+".mem.prof")
				}
				deepRuns[r] = runMeasuredCycle(t, &fix, true, cpuPath, memPath)
			}

			c := medianMetrics(classicRuns)
			d := medianMetrics(deepRuns)
			slowdown := 0.0
			if c.totalDur > 0 {
				slowdown = float64(d.totalDur) / float64(c.totalDur)
			}

			t.Logf("[%s] (%d nodes, %d cands, %d reqPods, %d CVs, %d heads)\n"+
				"  Classic : Snap=%7.2fms | CV=%5.2fms | Nom=%8.2fms | Proc=%7.2fms | Total=%8.2fms | Alloc=%6.1fMB | %s\n"+
				"  DeepWAS : Snap=%7.2fms | CV=%5.2fms | Nom=%8.2fms | Proc=%7.2fms | Total=%8.2fms | Alloc=%6.1fMB | GC=%d | Slowdown=%.1fx | %s",
				sc.name, len(fix.nodes), len(fix.admittedWls), sc.requestedPods, sc.crossCycleCVs, sc.pendingHeads,
				ms(c.snapDur), ms(c.cvSetupDur), ms(c.nomDur), ms(c.processDur), ms(c.totalDur), c.allocMB, formatOutcome(c),
				ms(d.snapDur), ms(d.cvSetupDur), ms(d.nomDur), ms(d.processDur), ms(d.totalDur), d.allocMB, d.numGC, slowdown, formatOutcome(d))

			if mdFile != nil {
				fmt.Fprintf(mdFile, "| %s | `%s` | Classic | %.2f | %.2f | %.2f | %.2f | %.2f | 1.0x | %.1f | %d | %d | %s |\n",
					sc.group, sc.name, ms(c.snapDur), ms(c.cvSetupDur), ms(c.nomDur), ms(c.processDur), ms(c.totalDur), c.allocMB, c.allocs, c.numGC, formatOutcome(c))
				fmt.Fprintf(mdFile, "| | `%s` | **DeepWAS** | %.2f | %.2f | %.2f | %.2f | **%.2f** | **%.1fx** | %.1f | %d | %d | %s |\n",
					sc.name, ms(d.snapDur), ms(d.cvSetupDur), ms(d.nomDur), ms(d.processDur), ms(d.totalDur), slowdown, d.allocMB, d.allocs, d.numGC, formatOutcome(d))
			}
			if csvWriter != nil {
				_ = csvWriter.Write([]string{
					sc.group, sc.name, strconv.Itoa(len(fix.nodes)), strconv.Itoa(len(fix.admittedWls)),
					strconv.Itoa(sc.podsPerWl), strconv.Itoa(sc.requestedPods), sc.tasMode, sc.quotaMode,
					strconv.Itoa(sc.crossCycleCVs), strconv.Itoa(sc.pendingHeads), strconv.Itoa(sc.terminatingResidualPods),
					fmt.Sprintf("%.2f", ms(c.snapDur)), fmt.Sprintf("%.2f", ms(c.nomDur)), fmt.Sprintf("%.2f", ms(c.processDur)), fmt.Sprintf("%.2f", ms(c.totalDur)), fmt.Sprintf("%.1f", c.allocMB), formatOutcome(c),
					fmt.Sprintf("%.2f", ms(d.snapDur)), fmt.Sprintf("%.2f", ms(d.cvSetupDur)), fmt.Sprintf("%.2f", ms(d.nomDur)), fmt.Sprintf("%.2f", ms(d.processDur)), fmt.Sprintf("%.2f", ms(d.totalDur)), fmt.Sprintf("%.1f", d.allocMB), strconv.FormatUint(d.allocs, 10), strconv.FormatUint(uint64(d.numGC), 10), formatOutcome(d),
					fmt.Sprintf("%.2f", slowdown),
				})
				csvWriter.Flush()
			}
		})
	}
}

// BenchmarkWAS2kBottlenecks provides a testing.B harness over the key 2,048-node
// committed-victim scenarios for standard `go test -bench -benchmem -cpuprofile`.
func BenchmarkWAS2kBottlenecks(b *testing.B) {
	setBaseWASPerfGates(b)
	targetNodes, _ := strconv.Atoi(os.Getenv("PERF_NODES"))
	selected := map[string]bool{
		"00_Baseline_ReqRack_Exact":       true,
		"01_CrossCycleCV_20_Preempt":      true,
		"03_CrossCycleCV_1000_DeferredFit": true,
		"08_ReqPods_200_CV20_NodeBound":   true,
		"12_MultiHead_8CQs_Cohort":        true,
		"14_Quota_Spare_2000c":            true,
		"21_Topo_32x64_Balanced_Sliced":   true,
	}

	for _, base := range curatedWAS2kScenarios() {
		if !selected[base.name] {
			continue
		}
		sc := base.scaledForQuick(targetNodes)
		fix := buildWAS2kFixture(sc)

		for _, mode := range []struct {
			name    string
			deepWAS bool
		}{
			{name: "classic", deepWAS: false},
			{name: "deepwas", deepWAS: true},
		} {
			b.Run(fmt.Sprintf("%s/mode=%s", sc.name, mode.name), func(b *testing.B) {
				b.ReportAllocs()
				setDeepWASGate(b, mode.deepWAS)
				ctx := ctrl.LoggerInto(b.Context(), logr.Discard())

				var simFactory simulator.Factory
				if mode.deepWAS {
					var err error
					simFactory, err = was.NewWASSimulatorFactory(klog.NewContext(ctx, logr.Discard()), nil)
					if err != nil {
						b.Fatalf("NewWASSimulatorFactory: %v", err)
					}
					// Populate virtual pod cache once outside the timed loop.
					warmSched, _ := setupWASPerfScheduler(b, ctx, &fix, true, simFactory)
					if _, err := warmSched.cache.Snapshot(ctx); err != nil {
						b.Fatalf("warmup Snapshot: %v", err)
					}
				}

				b.ResetTimer()
				for range b.N {
					b.StopTimer()
					sched, wg := setupWASPerfScheduler(b, ctx, &fix, mode.deepWAS, simFactory)
					b.StartTimer()
					sched.schedule(ctx)
					b.StopTimer()
					wg.Wait()
					b.StartTimer()
				}
			})
		}
	}
}
