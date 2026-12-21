package engine

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/resource"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/daemonset"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/engine/watchclient"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/linear"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/perpodvertical"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/clock"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/label"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

func TestEngineDaemonSetOwnedMetricsAndTargetValidation(t *testing.T) {
	t.Run("daemonset_target_registers_hostname_owned_metrics", func(t *testing.T) {
		id := policyID("default", "kube-system", "log-agent")
		client := &fakeXASServerClient{}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)
		pol := pb.Policy_builder{
			Id: id,
			Workload: pb.WorkloadRef_builder{
				Group:   new("apps"),
				Version: new("v1"),
				Kind:    new("DaemonSet"),
				Name:    new("log-agent"),
			}.Build(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"containers": "fluentbit"},
				}.Build(),
			},
		}.Build()

		updated, err := e.syncRecommenderMetrics(pol)
		if err != nil {
			t.Fatalf("syncRecommenderMetrics() error = %v", err)
		}
		defs := updated.GetRecommenderMetrics()["ds"].GetDefinitions()
		if len(defs) != 2 {
			t.Fatalf("Owned metric definitions len = %d, want 2", len(defs))
		}
		for _, m := range defs {
			if m.GetOwner() != "ds" {
				t.Errorf("Metric %q owner = %q, want %q", m.GetName(), m.GetOwner(), "ds")
			}
			if m.GetParams()["nodeLabel"] != label.Hostname {
				t.Errorf("Metric %q nodeLabel = %q, want %q", m.GetName(), m.GetParams()["nodeLabel"], label.Hostname)
			}
			if drop := m.GetLabel().GetDrop(); len(drop) != 1 || drop[0] != label.Pod {
				t.Errorf("Metric %q label.drop = %v, want [%s]", m.GetName(), drop, label.Pod)
			}
		}
	})

	t.Run("deployment_target_rejected_and_policy_skipped", func(t *testing.T) {
		id := policyID("default", "prod", "web")
		client := &recommendClient{}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)
		pol := pb.Policy_builder{
			Id: id,
			Workload: pb.WorkloadRef_builder{
				Group:   new("apps"),
				Version: new("v1"),
				Kind:    new("Deployment"),
				Name:    new("web"),
			}.Build(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"containers": "app"},
				}.Build(),
			},
		}.Build()

		_, err := e.syncRecommenderMetrics(pol)
		if err == nil || !strings.Contains(err.Error(), `DaemonSet recommender only supports DaemonSet targets, got "Deployment"`) {
			t.Fatalf("syncRecommenderMetrics() error = %v, want DaemonSet target validation error", err)
		}
		if ps := e.processPolicy(t.Context(), pol); ps != nil {
			t.Errorf("processPolicy() = %v, want nil for invalid non-DaemonSet target", ps)
		}
		if len(client.pushed) != 1 || !strings.Contains(client.pushed[0].GetRecommendation().GetMessage(), `DaemonSet recommender only supports DaemonSet targets, got "Deployment"`) {
			t.Errorf("processPolicy() pushed = %+v, want 1 error recommendation with DaemonSet target validation message", client.pushed)
		}
	})
}

func TestEngineDaemonSetHeterogeneousNodesPodRecreationAndOOMRecovery(t *testing.T) {
	const MiB = 1024 * 1024

	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)}
	id := policyID("default", "kube-system", "log-agent")
	pol := pb.Policy_builder{
		Id: id,
		Workload: pb.WorkloadRef_builder{
			Group:   new("apps"),
			Version: new("v1"),
			Kind:    new("DaemonSet"),
			Name:    new("log-agent"),
		}.Build(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{
				Name:        new("ds"),
				Recommender: new("daemonset"),
				Params: map[string]string{
					"cpuSafetyMargin":    "1",
					"memorySafetyMargin": "1",
				},
			}.Build(),
		},
	}.Build()

	initialWorkload := pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{Name: new("log-agent-east1")}.Build(),
			pb.PodState_builder{Name: new("log-agent-west1")}.Build(),
		},
	}.Build()

	client := &recommendClient{policies: []*pb.Policy{pol}, workload: initialWorkload}
	e := newTestEngine(t, client,
		map[string]string{"daemonset": "DaemonSet"},
		map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
	)
	e.clock = clk
	e.eventsWatching = true

	// 1. Tick discovers the DaemonSet policy and syncs its node-sliced owned metrics.
	e.Tick(t.Context())
	if len(e.state) != 1 {
		t.Fatalf("Engine state size after Tick = %d, want 1", len(e.state))
	}

	// Mark initial WatchEvents Synced with 1h retention.
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Synced:         pb.WatchEventsSynced_builder{}.Build(),
		}.Build(),
	})

	// 2. Heterogeneous ControlMetrics arrive for node-east and node-west.
	nodeMetric := func(name, node string, val float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new(name),
			Value: new(val),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Hostname), Value: new(node)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("fluentbit")}.Build(),
			},
		}.Build()
	}
	ownedCM := pb.ControlMetrics_builder{
		LabelledMetrics: []*pb.LabelledControlMetrics{
			nodeMetric("cpu", "node-east", 0.6),
			nodeMetric("memory", "node-east", 400*MiB),
			nodeMetric("cpu", "node-west", 0.12),
			nodeMetric("memory", "node-west", 100*MiB),
		},
	}.Build()

	e.handleControlMetricsUpdate(t.Context(), pb.ControlMetricsEvent_builder{
		Id:                        id,
		RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ds": ownedCM},
		ReadyReplicas:             new(int32(2)),
	}.Build())

	if len(client.pushed) != 1 {
		t.Fatalf("Pushed recommendations after ControlMetrics = %d, want 1", len(client.pushed))
	}
	rec1 := client.pushed[0].GetRecommendation()
	byNode1 := map[string]map[string]string{}
	for _, lcr := range rec1.GetLabelledContainerResources() {
		if lcr.GetLabel().GetKey() != label.Hostname {
			t.Errorf("Label key = %q, want %q", lcr.GetLabel().GetKey(), label.Hostname)
		}
		byNode1[lcr.GetLabel().GetValue()] = lcr.GetContainerResources().GetRequests()
	}
	if byNode1["node-east"]["cpu"] != "600m" || byNode1["node-west"]["cpu"] != "120m" {
		t.Errorf("Heterogeneous CPU recommendations = %v, want node-east=600m node-west=120m", byNode1)
	}
	if fb := rec1.GetWorkloadResources()[0].GetRequests(); fb["cpu"] != "600m" || fb["memory"] != "419430400" {
		t.Errorf("Workload fallback = %v, want cpu=600m memory=419430400", fb)
	}

	// 3. Old pod log-agent-east1 OOMKills at 1000Mi and is recreated on node-east
	// as log-agent-east2; OOM bump (1000Mi * 1.2 = 1200Mi) must apply to node-east
	// without disturbing node-west.
	client.workload = pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{Name: new("log-agent-east2")}.Build(),
			pb.PodState_builder{Name: new("log-agent-west1")}.Build(),
		},
	}.Build()
	client.pushed = nil

	oomEv := pb.PodEvent_builder{
		Id:        new("uid-east1/fluentbit/oom/1"),
		Timestamp: timestamppb.New(clk.Now()),
		PodName:   new("log-agent-east1"),
		NodeName:  new("node-east"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new("fluentbit"),
			ContainerMemoryLimitBytes: new(int64(1000 * MiB)),
			ExitCode:                  new(int32(137)),
		}.Build(),
	}.Build()
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Added: pb.PolicyEventsAdded_builder{
				Id:     id,
				Events: []*pb.PodEvent{oomEv},
			}.Build(),
		}.Build(),
	})

	if len(client.pushed) != 1 {
		t.Fatalf("Pushed recommendations after OOM event = %d, want 1", len(client.pushed))
	}
	byNode2 := map[string]map[string]string{}
	for _, lcr := range client.pushed[0].GetRecommendation().GetLabelledContainerResources() {
		byNode2[lcr.GetLabel().GetValue()] = lcr.GetContainerResources().GetRequests()
	}
	wantEastMem := resource.MustParse("1258291200") // 1200Mi
	wantWestMem := resource.MustParse("104857600")  // 100Mi
	if got := resource.MustParse(byNode2["node-east"]["memory"]); got.Cmp(wantEastMem) != 0 {
		t.Errorf("Node %q memory after OOM = %s, want %s", "node-east", got.String(), wantEastMem.String())
	}
	if got := resource.MustParse(byNode2["node-west"]["memory"]); got.Cmp(wantWestMem) != 0 {
		t.Errorf("Node %q memory after OOM = %s, want %s", "node-west", got.String(), wantWestMem.String())
	}

	// 4. Tick refreshes workload with recreated pod log-agent-east2; node-east keeps its OOM floor.
	client.pushed = nil
	e.Tick(t.Context())
	if len(client.pushed) != 1 {
		t.Fatalf("Pushed recommendations after pod recreation Tick = %d, want 1", len(client.pushed))
	}
	byNode3 := map[string]map[string]string{}
	for _, lcr := range client.pushed[0].GetRecommendation().GetLabelledContainerResources() {
		byNode3[lcr.GetLabel().GetValue()] = lcr.GetContainerResources().GetRequests()
	}
	if got := resource.MustParse(byNode3["node-east"]["memory"]); got.Cmp(wantEastMem) != 0 {
		t.Errorf("Node %q memory after pod recreation = %s, want %s", "node-east", got.String(), wantEastMem.String())
	}

	// 5. After retention expires (2h > 1h), Tick prunes the OOM and node-east reverts to 400Mi.
	clk.CurrentTime = clk.CurrentTime.Add(2 * time.Hour)
	client.pushed = nil
	e.Tick(t.Context())
	if len(client.pushed) != 1 {
		t.Fatalf("Pushed recommendations after OOM expiry Tick = %d, want 1", len(client.pushed))
	}
	byNode4 := map[string]map[string]string{}
	for _, lcr := range client.pushed[0].GetRecommendation().GetLabelledContainerResources() {
		byNode4[lcr.GetLabel().GetValue()] = lcr.GetContainerResources().GetRequests()
	}
	wantRecoveredMem := resource.MustParse("419430400") // 400Mi
	if got := resource.MustParse(byNode4["node-east"]["memory"]); got.Cmp(wantRecoveredMem) != 0 {
		t.Errorf("Node %q memory after OOM expiry = %s, want %s", "node-east", got.String(), wantRecoveredMem.String())
	}
}

func TestEngineMultiRecommenderInvalidDryRunDoesNotFreezeActiveDaemonSet(t *testing.T) {
	const MiB = 1024 * 1024

	clk := &clock.FakeClock{CurrentTime: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)}
	id := policyID("default", "prod", "multi-rec")
	wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()
	workload := pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{Name: new("agent-1")}.Build(),
		},
	}.Build()

	nodeMetric := func(name, node string, val float64) *pb.LabelledControlMetrics {
		return pb.LabelledControlMetrics_builder{
			Name:  new(name),
			Value: new(val),
			Labels: []*pb.MetricLabel{
				pb.MetricLabel_builder{Key: new(label.Hostname), Value: new(node)}.Build(),
				pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
			},
		}.Build()
	}
	dsCM := pb.ControlMetrics_builder{
		LabelledMetrics: []*pb.LabelledControlMetrics{
			nodeMetric("cpu", "node-1", 0.05),
			nodeMetric("memory", "node-1", 32*MiB),
		},
	}.Build()

	initialPol := pb.Policy_builder{
		Id:       id,
		Workload: wlRef,
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{
				Name:        new("ds"),
				Recommender: new("daemonset"),
				Mode:        new("Active"),
				Params:      map[string]string{"minMemory": "64Mi"},
			}.Build(),
			pb.RecommenderDefinition_builder{
				Name:        new("canary"),
				Recommender: new("daemonset"),
				Mode:        new("DryRun"),
				Params:      map[string]string{"minMemory": "64Mi"},
			}.Build(),
		},
	}.Build()

	client := &recommendClient{
		policies: []*pb.Policy{initialPol},
		workload: workload,
		controlMetrics: pb.GetControlMetricsResponse_builder{
			ReadyReplicas:             new(int32(1)),
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ds": dsCM, "canary": dsCM},
		}.Build(),
	}
	e := newTestEngine(t, client,
		map[string]string{"daemonset": "DaemonSet"},
		map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
	)
	e.clock = clk
	e.eventsWatching = true

	// Initial Tick + WatchEvents Synced evaluates both ds and canary using fetched ControlMetrics.
	e.Tick(t.Context())
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Synced:         pb.WatchEventsSynced_builder{}.Build(),
		}.Build(),
	})
	if len(client.pushed) != 2 {
		t.Fatalf("Initial pushed recommendations = %d, want 2 (ds and canary)", len(client.pushed))
	}

	// Edit policy: raise Active ds minMemory to 256Mi AND break DryRun canary with an unknown param.
	editedPol := pb.Policy_builder{
		Id:       id,
		Workload: wlRef,
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{
				Name:        new("ds"),
				Recommender: new("daemonset"),
				Mode:        new("Active"),
				Params:      map[string]string{"minMemory": "256Mi"},
			}.Build(),
			pb.RecommenderDefinition_builder{
				Name:        new("canary"),
				Recommender: new("daemonset"),
				Mode:        new("DryRun"),
				Params:      map[string]string{"cpu_percentile": "p95"},
			}.Build(),
		},
		RecommenderMetrics: e.state[policy.IDFromProto(id)].policy.GetRecommenderMetrics(),
	}.Build()
	client.policies = []*pb.Policy{editedPol}
	client.controlMetrics = pb.GetControlMetricsResponse_builder{
		ReadyReplicas:             new(int32(1)),
		RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ds": dsCM},
	}.Build()
	client.pushed = nil

	e.Tick(t.Context())

	// Expect canary error status AND immediate updated ds recommendation (256Mi) on the same Tick!
	byName := make(map[string]*pb.Recommendation)
	for _, req := range client.pushed {
		byName[req.GetRecommenderName()] = req.GetRecommendation()
	}
	canaryRec := byName["canary"]
	if canaryRec == nil || !strings.Contains(canaryRec.GetMessage(), `unknown parameter "cpu_percentile"`) {
		t.Fatalf("canary recommendation = %v, want unknown parameter error", canaryRec)
	}
	dsRec := byName["ds"]
	if dsRec == nil || len(dsRec.GetLabelledContainerResources()) != 1 {
		t.Fatalf("ds recommendation = %v, want active recommendation for node-1", dsRec)
	}
	want256Mi := resource.MustParse("256Mi")
	gotMem := resource.MustParse(dsRec.GetLabelledContainerResources()[0].GetContainerResources().GetRequests()["memory"])
	if gotMem.Cmp(want256Mi) != 0 {
		t.Errorf("ds memory after editing minMemory while canary is invalid = %s, want %s", gotMem.String(), want256Mi.String())
	}

	// An OOMKill event must still re-evaluate healthy Active ds while skipping invalid canary.
	client.pushed = nil
	oomEv := pb.PodEvent_builder{
		Id:        new("uid-1/agent/oom/1"),
		Timestamp: timestamppb.New(clk.Now()),
		PodName:   new("agent-1"),
		NodeName:  new("node-1"),
		OomKilled: pb.OOMKilledEvent_builder{
			ContainerName:             new("agent"),
			ContainerMemoryLimitBytes: new(int64(500 * MiB)),
			ExitCode:                  new(int32(137)),
		}.Build(),
	}.Build()
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Added:          pb.PolicyEventsAdded_builder{Id: id, Events: []*pb.PodEvent{oomEv}}.Build(),
		}.Build(),
	})
	if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "ds" {
		t.Fatalf("OOM pushed recommendations = %+v, want only healthy ds", client.pushed)
	}
	gotOOMMem := resource.MustParse(client.pushed[0].GetRecommendation().GetLabelledContainerResources()[0].GetContainerResources().GetRequests()["memory"])
	wantOOMMem := resource.MustParse("629145600") // 500Mi * 1.2 = 600Mi
	if gotOOMMem.Cmp(wantOOMMem) != 0 {
		t.Errorf("ds memory after OOM while canary is invalid = %s, want %s", gotOOMMem.String(), wantOOMMem.String())
	}
}

func TestEngineColdStartEvaluatesHydratedControlMetricsOnTick(t *testing.T) {
	const MiB = 1024 * 1024

	id := policyID("default", "prod", "hydrated-ds")
	pol := pb.Policy_builder{
		Id:       id,
		Workload: pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build(),
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{
				Name:        new("ds"),
				Recommender: new("daemonset"),
				Params:      map[string]string{"cpuSafetyMargin": "1", "memorySafetyMargin": "1"},
			}.Build(),
		},
	}.Build()
	workload := pb.Workload_builder{
		Pods: []*pb.PodState{pb.PodState_builder{Name: new("agent-1")}.Build()},
	}.Build()
	hydratedCM := pb.ControlMetrics_builder{
		LabelledMetrics: []*pb.LabelledControlMetrics{
			pb.LabelledControlMetrics_builder{
				Name:  new("memory"),
				Value: new(float64(300 * MiB)),
				Labels: []*pb.MetricLabel{
					pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
					pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
				},
			}.Build(),
		},
	}.Build()

	client := &recommendClient{
		policies: []*pb.Policy{pol},
		workload: workload,
		controlMetrics: pb.GetControlMetricsResponse_builder{
			ReadyReplicas:             new(int32(1)),
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{"ds": hydratedCM},
		}.Build(),
	}
	e := newTestEngine(t, client,
		map[string]string{"daemonset": "DaemonSet"},
		map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
	)
	// Mirrors Engine.Run: eventsWatching is set true before the initial Tick.
	e.eventsWatching = true

	// Initial Tick fetches hydrated ControlMetrics and defers EventRecommender until Synced.
	e.Tick(t.Context())
	if len(client.pushed) != 0 {
		t.Fatalf("Pushed recommendations before WatchEvents Synced = %d, want 0", len(client.pushed))
	}

	// Once WatchEvents Synced arrives (even with 0 OOM events and 0 WatchControlMetrics events),
	// the hydrated metrics cached during Tick immediately produce a recommendation.
	e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
		Msg: pb.WatchEventsResponse_builder{
			EventRetention: durationpb.New(time.Hour),
			Synced:         pb.WatchEventsSynced_builder{}.Build(),
		}.Build(),
	})
	if len(client.pushed) != 1 {
		t.Fatalf("Pushed recommendations after Synced = %d, want 1", len(client.pushed))
	}
	gotMem := resource.MustParse(client.pushed[0].GetRecommendation().GetLabelledContainerResources()[0].GetContainerResources().GetRequests()["memory"])
	wantMem := resource.MustParse("314572800") // 300Mi
	if gotMem.Cmp(wantMem) != 0 {
		t.Errorf("Hydrated cold-start memory recommendation = %s, want %s", gotMem.String(), wantMem.String())
	}
}

func TestEngineClearsOwnedMetricsErrorWhenFixedWithoutControlMetrics(t *testing.T) {
	t.Run("single_recommender_policy_clears_error_on_idle_fix", func(t *testing.T) {
		id := policyID("default", "prod", "idle-ds")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		brokenPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"unknownParam": "1"},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{brokenPol},
			workload: &pb.Workload{},
			// controlMetrics == nil -> GetControlMetrics returns codes.NotFound.
		}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)

		// Tick 1: broken config pushes validation error status.
		e.Tick(t.Context())
		if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "ds" || !strings.Contains(client.pushed[0].GetRecommendation().GetMessage(), `unknown parameter "unknownParam"`) {
			t.Fatalf("Tick 1 pushed = %+v, want 1 error status for ds", client.pushed)
		}

		// Tick 2: still broken -> does NOT clear error.
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() || !strings.Contains(client.pushed[0].GetRecommendation().GetMessage(), `unknown parameter "unknownParam"`) {
			t.Fatalf("Tick 2 (still broken) pushed = %+v, want error status retained", client.pushed)
		}

		// Tick 3: user fixes config while workload has no ControlMetrics yet.
		fixedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
				}.Build(),
			},
		}.Build()
		client.policies = []*pb.Policy{fixedPol}
		client.pushed = nil

		e.Tick(t.Context())
		if len(client.pushed) != 1 {
			t.Fatalf("Tick 3 (fixed without metrics) pushed = %d requests, want 1 clearing request: %+v", len(client.pushed), client.pushed)
		}
		if client.pushed[0].GetRecommenderName() != "ds" || client.pushed[0].HasRecommendation() {
			t.Errorf("Tick 3 clearing request = (name=%q, hasRec=%v), want (name=%q, hasRec=false)",
				client.pushed[0].GetRecommenderName(), client.pushed[0].HasRecommendation(), "ds")
		}

		// Tick 4: no redundant clearing push once already cleared.
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Errorf("Tick 4 pushed = %+v, want 0 after error already cleared", client.pushed)
		}
	})

	t.Run("multi_recommender_policy_clears_fixed_recommender_even_when_other_has_metrics", func(t *testing.T) {
		id := policyID("default", "prod", "mixed-ds")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		brokenPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("qps")}.Build(),
			},
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("lin"),
					Recommender: new("linear"),
					Params:      map[string]string{"metric": "qps", "target": "10"},
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"badFlag": "true"},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{brokenPol},
			workload: &pb.Workload{},
			// ControlMetrics has policy-wide qps for lin, but NO owned metrics for ds yet.
			controlMetrics: pb.GetControlMetricsResponse_builder{
				ReadyReplicas:  new(int32(2)),
				ControlMetrics: pb.ControlMetrics_builder{Values: map[string]float64{"qps": 20}}.Build(),
			}.Build(),
		}
		e := newTestEngine(t, client,
			map[string]string{"linear": "Linear", "daemonset": "DaemonSet"},
			map[string]Recommender{"Linear": &linear.LinearRecommender{}, "DaemonSet": &daemonset.Recommender{}},
		)

		// Tick 1: ds pushes error; lin pushes normal recommendation.
		e.Tick(t.Context())

		// Tick 2: fix ds while ds still has no owned metric samples.
		fixedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics:  brokenPol.GetMetrics(),
			Scaling: []*pb.RecommenderDefinition{
				brokenPol.GetScaling()[0],
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
				}.Build(),
			},
		}.Build()
		client.policies = []*pb.Policy{fixedPol}
		client.pushed = nil

		e.Tick(t.Context())
		var sawLin, sawDSStatus bool
		for _, req := range client.pushed {
			switch req.GetRecommenderName() {
			case "lin":
				if req.HasRecommendation() && req.GetRecommendation().GetReplicas() == 4 {
					sawLin = true
				}
			case "ds":
				if !req.HasRecommendation() {
					t.Errorf("Unexpected nil clear overwriting fresh ds status")
				} else if req.GetRecommendation().GetMessage() == "no slice control metrics available" {
					sawDSStatus = true
				} else {
					t.Errorf("Unexpected ds recommendation = %+v, want 'no slice control metrics available'", req.GetRecommendation())
				}
			}
		}
		if !sawLin {
			t.Errorf("Expected lin recommendation to still be pushed, got %+v", client.pushed)
		}
		if !sawDSStatus {
			t.Errorf("Expected fresh ds status replacing old validation error without redundant nil clear, got %+v", client.pushed)
		}
	})

	t.Run("multi_recommender_policy_clears_error_when_deferred_on_event_sync", func(t *testing.T) {
		id := policyID("default", "prod", "mixed-ds-deferred")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		brokenPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("qps")}.Build(),
			},
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("lin"),
					Recommender: new("linear"),
					Params:      map[string]string{"metric": "qps", "target": "10"},
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"badFlag": "true"},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{brokenPol},
			workload: &pb.Workload{},
			controlMetrics: pb.GetControlMetricsResponse_builder{
				ReadyReplicas:  new(int32(2)),
				ControlMetrics: pb.ControlMetrics_builder{Values: map[string]float64{"qps": 20}}.Build(),
			}.Build(),
		}
		e := newTestEngine(t, client,
			map[string]string{"linear": "Linear", "daemonset": "DaemonSet"},
			map[string]Recommender{"Linear": &linear.LinearRecommender{}, "DaemonSet": &daemonset.Recommender{}},
		)
		e.eventsWatching = true // EventRecommenders deferred before WatchEvents Synced

		e.Tick(t.Context())

		fixedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics:  brokenPol.GetMetrics(),
			Scaling: []*pb.RecommenderDefinition{
				brokenPol.GetScaling()[0],
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
				}.Build(),
			},
		}.Build()
		client.policies = []*pb.Policy{fixedPol}
		client.pushed = nil

		e.Tick(t.Context())
		var sawLin, sawDSClear bool
		for _, req := range client.pushed {
			switch req.GetRecommenderName() {
			case "lin":
				if req.HasRecommendation() && req.GetRecommendation().GetReplicas() == 4 {
					sawLin = true
				}
			case "ds":
				if !req.HasRecommendation() {
					sawDSClear = true
				} else {
					t.Errorf("Unexpected non-nil recommendation for deferred ds: %+v", req.GetRecommendation())
				}
			}
		}
		if !sawLin {
			t.Errorf("Expected lin recommendation to still be pushed, got %+v", client.pushed)
		}
		if !sawDSClear {
			t.Errorf("Expected clearing UpdateRecommenderState (Recommendation=nil) for deferred ds, got %+v", client.pushed)
		}
	})
}

func TestEngineTickReevaluatesCachedMetricsOnWorkloadChange(t *testing.T) {
	const MiB = 1024 * 1024

	id := policyID("default", "prod", "multi-ctr-ds")
	wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()
	pol := pb.Policy_builder{
		Id:       id,
		Workload: wlRef,
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{
				Name:        new("ds"),
				Recommender: new("daemonset"),
				Params:      map[string]string{"cpuSafetyMargin": "1", "memorySafetyMargin": "1"},
			}.Build(),
		},
	}.Build()

	twoContainerWL := pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{
				Name: new("agent-1"),
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("agent")}.Build(),
					pb.ContainerState_builder{Name: new("sidecar")}.Build(),
				},
			}.Build(),
		},
	}.Build()
	oneContainerWL := pb.Workload_builder{
		Pods: []*pb.PodState{
			pb.PodState_builder{
				Name: new("agent-1"),
				Containers: []*pb.ContainerState{
					pb.ContainerState_builder{Name: new("agent")}.Build(),
				},
			}.Build(),
		},
	}.Build()

	// Historical decaying histograms still hold both "agent" and removed "sidecar".
	steadyCM := pb.GetControlMetricsResponse_builder{
		ReadyReplicas: new(int32(1)),
		RecommenderControlMetrics: map[string]*pb.ControlMetrics{
			"ds": pb.ControlMetrics_builder{
				LabelledMetrics: []*pb.LabelledControlMetrics{
					pb.LabelledControlMetrics_builder{
						Name:  new("memory"),
						Value: new(float64(128 * MiB)),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
							pb.MetricLabel_builder{Key: new(label.Container), Value: new("agent")}.Build(),
						},
					}.Build(),
					pb.LabelledControlMetrics_builder{
						Name:  new("memory"),
						Value: new(float64(64 * MiB)),
						Labels: []*pb.MetricLabel{
							pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
							pb.MetricLabel_builder{Key: new(label.Container), Value: new("sidecar")}.Build(),
						},
					}.Build(),
				},
			}.Build(),
		},
	}.Build()

	client := &recommendClient{
		policies:       []*pb.Policy{pol},
		workload:       twoContainerWL,
		controlMetrics: steadyCM,
	}
	e := newTestEngine(t, client,
		map[string]string{"daemonset": "DaemonSet"},
		map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
	)

	// Tick 1: both containers present -> 2 labeled slices emitted.
	e.Tick(t.Context())
	if len(client.pushed) != 1 || len(client.pushed[0].GetRecommendation().GetLabelledContainerResources()) != 2 {
		t.Fatalf("Tick 1 pushed = %+v, want 1 recommendation with 2 container slices", client.pushed)
	}

	// Tick 2: steady workload -> no redundant re-evaluation.
	client.pushed = nil
	e.Tick(t.Context())
	if len(client.pushed) != 0 {
		t.Fatalf("Tick 2 (unchanged workload) pushed = %d, want 0", len(client.pushed))
	}

	// Tick 3: "sidecar" removed from DaemonSet while ControlMetrics stay unchanged ->
	// Tick must re-evaluate cached lastMetrics against updated workload and drop "sidecar".
	client.workload = oneContainerWL
	client.pushed = nil
	e.Tick(t.Context())
	if len(client.pushed) != 1 {
		t.Fatalf("Tick 3 (workload changed) pushed = %d recommendations, want 1", len(client.pushed))
	}
	slices := client.pushed[0].GetRecommendation().GetLabelledContainerResources()
	if len(slices) != 1 || slices[0].GetContainerResources().GetContainerName() != "agent" {
		t.Errorf("Tick 3 labeled resources = %+v, want only [agent]", slices)
	}
	wlRes := client.pushed[0].GetRecommendation().GetWorkloadResources()
	if len(wlRes) != 1 || wlRes[0].GetContainerName() != "agent" {
		t.Errorf("Tick 3 workload resources = %+v, want only [agent]", wlRes)
	}

	// Tick 4: subsequent steady tick does not re-evaluate again.
	client.pushed = nil
	e.Tick(t.Context())
	if len(client.pushed) != 0 {
		t.Fatalf("Tick 4 (settled workload) pushed = %d, want 0", len(client.pushed))
	}
}

func TestEngineClearsStaleStatusWhenPolicyMetricEditWipesControlMetrics(t *testing.T) {
	const MiB = 1024 * 1024

	t.Run("clears_stale_recommendation_when_control_metrics_cleared_to_not_found", func(t *testing.T) {
		id := policyID("default", "prod", "ppv-mode-switch")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("Deployment"), Name: new("app")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ppv"),
					Recommender: new("per-pod-vertical"),
					Params: map[string]string{
						"resourceLevel":       "Container",
						"controlledResources": "cpu",
						"labelKey":            label.Hostname,
						"minCpu":              "50m",
					},
				}.Build(),
				pb.RecommenderDefinition_builder{
					Name:        new("sched"),
					Recommender: new("cron"),
				}.Build(),
			},
		}.Build()

		cpuCM := pb.GetControlMetricsResponse_builder{
			ReadyReplicas: new(int32(1)),
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{
				"ppv": pb.ControlMetrics_builder{
					LabelledMetrics: []*pb.LabelledControlMetrics{
						pb.LabelledControlMetrics_builder{
							Name:  new("cpu"),
							Value: new(0.05),
							Labels: []*pb.MetricLabel{
								pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
								pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()

		cronRec := &recordingPeriodicRecommender{rec: nil}
		client := &recommendClient{
			policies:       []*pb.Policy{initialPol},
			workload:       &pb.Workload{},
			controlMetrics: cpuCM,
		}
		e := newTestEngine(t, client,
			map[string]string{"per-pod-vertical": "PerPodVertical", "cron": "Cron"},
			map[string]Recommender{"PerPodVertical": &perpodvertical.PerPodVerticalRecommender{}, "Cron": cronRec},
		)

		// Tick 1: emits Container-level CPU recommendation.
		e.Tick(t.Context())
		if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "ppv" || !client.pushed[0].HasRecommendation() {
			t.Fatalf("Tick 1 pushed = %+v, want 1 Container-level CPU recommendation for ppv", client.pushed)
		}

		// Tick 2: edit policy to Pod-level memory only while xas-server wiped ControlMetrics (NotFound).
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ppv"),
					Recommender: new("per-pod-vertical"),
					Params: map[string]string{
						"resourceLevel":       "Pod",
						"controlledResources": "memory",
						"labelKey":            label.Hostname,
						"minMemory":           "64Mi",
					},
				}.Build(),
				initialPol.GetScaling()[1],
			},
		}.Build()
		client.policies = []*pb.Policy{editedPol}
		client.controlMetrics = nil // GetControlMetrics returns codes.NotFound
		client.pushed = nil

		e.Tick(t.Context())
		if len(client.pushed) != 1 {
			t.Fatalf("Tick 2 pushed = %d requests (%+v), want 1 clearing request for ppv only (never cron)", len(client.pushed), client.pushed)
		}
		if client.pushed[0].GetRecommenderName() != "ppv" || client.pushed[0].HasRecommendation() {
			t.Errorf("Tick 2 request = (name=%q, hasRec=%v), want (name=%q, hasRec=false)",
				client.pushed[0].GetRecommenderName(), client.pushed[0].HasRecommendation(), "ppv")
		}
	})

	t.Run("preserves_applicable_oom_floor_without_nil_flicker_on_metric_edit", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		id := policyID("default", "prod", "ds-oom-edit")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"cpuHalfLife": "24h", "memoryHalfLife": "24h"},
				}.Build(),
			},
		}.Build()
		workload := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name:       new("agent-1"),
					Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app")}.Build()},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{initialPol},
			workload: workload,
		}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)
		e.clock = clk
		e.Tick(t.Context())

		// Record active OOM event.
		oomEv := pb.PodEvent_builder{
			Id:        new("uid-1/app/oom/1"),
			Timestamp: timestamppb.New(clk.Now()),
			PodName:   new("agent-1"),
			NodeName:  new("node-1"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(200 * MiB)),
				ExitCode:                  new(int32(137)),
			}.Build(),
		}.Build()
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Added:          pb.PolicyEventsAdded_builder{Id: id, Events: []*pb.PodEvent{oomEv}}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Synced:         pb.WatchEventsSynced_builder{}.Build(),
			}.Build(),
		})

		// Change half-life while ControlMetrics == nil: active OOM floor must be
		// re-evaluated and pushed directly with ZERO nil-clearing flicker.
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"cpuHalfLife": "12h", "memoryHalfLife": "12h"},
				}.Build(),
			},
		}.Build()
		client.policies = []*pb.Policy{editedPol}
		client.pushed = nil

		e.Tick(t.Context())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() || len(client.pushed[0].GetRecommendation().GetLabelledContainerResources()) != 1 {
			t.Fatalf("Tick after half-life edit with active OOM pushed = %+v, want single OOM-backed recommendation with no nil clear", client.pushed)
		}
	})

	t.Run("inter_tick_push_cancels_retried_pending_clear", func(t *testing.T) {
		id := policyID("default", "prod", "retry-clear-cancel")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("Deployment"), Name: new("app")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ppv"),
					Recommender: new("per-pod-vertical"),
					Params: map[string]string{
						"resourceLevel":       "Container",
						"controlledResources": "cpu",
						"labelKey":            label.Hostname,
						"minCpu":              "50m",
					},
				}.Build(),
			},
		}.Build()
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ppv"),
					Recommender: new("per-pod-vertical"),
					Params: map[string]string{
						"resourceLevel":       "Pod",
						"controlledResources": "memory",
						"labelKey":            label.Hostname,
						"minMemory":           "64Mi",
					},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{initialPol},
			workload: &pb.Workload{},
		}
		e := newTestEngine(t, client,
			map[string]string{"per-pod-vertical": "PerPodVertical"},
			map[string]Recommender{"PerPodVertical": &perpodvertical.PerPodVerticalRecommender{}},
		)

		// Tick 1: register initial policy.
		e.Tick(t.Context())

		// Tick 2: edit policy while GetControlMetrics is NotFound AND clear push hits transient error.
		client.policies = []*pb.Policy{editedPol}
		client.pushErr = status.Error(codes.Unavailable, "transient")
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 pushed = %+v, want 0 due to transient push error", client.pushed)
		}

		// Between Tick 2 and Tick 3: transient error resolves and WatchControlMetrics delivers fresh memory metrics.
		client.pushErr = nil
		e.handleControlMetricsUpdate(t.Context(), pb.ControlMetricsEvent_builder{
			Id:            id,
			ReadyReplicas: new(int32(1)),
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{
				"ppv": pb.ControlMetrics_builder{
					LabelledMetrics: []*pb.LabelledControlMetrics{
						pb.LabelledControlMetrics_builder{
							Name:  new("memory"),
							Value: new(float64(128 * MiB)),
							Labels: []*pb.MetricLabel{
								pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() {
			t.Fatalf("Inter-tick push = %+v, want 1 valid Pod-level memory recommendation", client.pushed)
		}

		// Tick 3: steady policy & workload — must NOT replay the cancelled pending clear!
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 3 clobbered fresh inter-tick recommendation with stale pending clear: %+v", client.pushed)
		}
	})

	t.Run("transient_fetch_workload_error_on_metric_edit_does_not_resurrect_wiped_metrics", func(t *testing.T) {
		id := policyID("default", "prod", "workload-err-metric-edit")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("Deployment"), Name: new("app")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ppv"),
					Recommender: new("per-pod-vertical"),
					Params: map[string]string{
						"resourceLevel":       "Container",
						"controlledResources": "cpu",
						"labelKey":            label.Hostname,
						"minCpu":              "50m",
					},
				}.Build(),
			},
		}.Build()
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ppv"),
					Recommender: new("per-pod-vertical"),
					Params: map[string]string{
						"resourceLevel":       "Pod",
						"controlledResources": "memory",
						"labelKey":            label.Hostname,
						"minMemory":           "64Mi",
					},
				}.Build(),
			},
		}.Build()

		cpuCM := pb.GetControlMetricsResponse_builder{
			ReadyReplicas: new(int32(1)),
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{
				"ppv": pb.ControlMetrics_builder{
					LabelledMetrics: []*pb.LabelledControlMetrics{
						pb.LabelledControlMetrics_builder{
							Name:  new("cpu"),
							Value: new(0.05),
							Labels: []*pb.MetricLabel{
								pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
								pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies:       []*pb.Policy{initialPol},
			workload:       &pb.Workload{},
			controlMetrics: cpuCM,
		}
		e := newTestEngine(t, client,
			map[string]string{"per-pod-vertical": "PerPodVertical"},
			map[string]Recommender{"PerPodVertical": &perpodvertical.PerPodVerticalRecommender{}},
		)

		// Tick 1: emits Container-level CPU recommendation and caches lastMetrics.
		e.Tick(t.Context())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() {
			t.Fatalf("Tick 1 pushed = %+v, want initial CPU recommendation", client.pushed)
		}

		// Tick 2: policy metric/mode edit arrives on the SAME Tick as a transient GetWorkload error
		// (xas-server already wiped ControlMetrics -> NotFound).
		// Must wipe stale lastMetrics and DEFER the nil clear while GetWorkload is down
		// (so active OOM floors or untouched metrics cannot be wiped during workload outages).
		client.policies = []*pb.Policy{editedPol}
		client.controlMetrics = nil
		client.workloadErr = status.Error(codes.Unavailable, "transient workload error")
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 (GetWorkload down) pushed = %+v, want 0 (deferred until workload recovers)", client.pushed)
		}

		// Tick 3: GetWorkload recovers while ControlMetrics is still NotFound ->
		// must NOT resurrect pre-edit CPU metrics, and must emit the single nil clear cleanly.
		client.workloadErr = nil
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "ppv" || client.pushed[0].HasRecommendation() {
			t.Fatalf("Tick 3 (after GetWorkload recovery) pushed = %+v, want 1 nil clearing request for ppv", client.pushed)
		}

		// Tick 4: settled -> pushes nothing.
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 4 pushed = %+v, want 0", client.pushed)
		}
	})

	t.Run("policy_edit_before_watch_events_synced_does_not_wipe_persisted_oom_floor", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		id := policyID("default", "prod", "pre-sync-edit")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"minCpu": "50m"},
				}.Build(),
			},
		}.Build()
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"minCpu": "60m"},
				}.Build(),
			},
		}.Build()
		workload := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name:       new("agent-1"),
					Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app")}.Build()},
				}.Build(),
			},
		}.Build()
		hydratedCM := pb.GetControlMetricsResponse_builder{
			ReadyReplicas: new(int32(1)),
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{
				"ds": pb.ControlMetrics_builder{
					LabelledMetrics: []*pb.LabelledControlMetrics{
						pb.LabelledControlMetrics_builder{
							Name:  new("memory"),
							Value: new(float64(64 * MiB)),
							Labels: []*pb.MetricLabel{
								pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
								pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies:       []*pb.Policy{initialPol},
			workload:       workload,
			controlMetrics: hydratedCM,
		}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)
		e.clock = clk
		e.eventsWatching = true // Initial WatchEvents Synced has not arrived yet.

		// Tick 1: defers EventRecommender until Synced.
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 1 pushed = %+v, want 0 before Synced", client.pushed)
		}

		// Tick 2: policy edited BEFORE Synced arrives -> must NOT emit nil clear!
		client.policies = []*pb.Policy{editedPol}
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 (edit before Synced) wiped persisted OOM floor with: %+v", client.pushed)
		}

		// WatchEvents delivers persisted OOM + Synced -> evaluates with OOM floor and retires pending clear.
		oomEv := pb.PodEvent_builder{
			Id:        new("uid-1/app/oom/1"),
			Timestamp: timestamppb.New(clk.Now()),
			PodName:   new("agent-1"),
			NodeName:  new("node-1"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(256 * MiB)),
				ExitCode:                  new(int32(137)),
			}.Build(),
		}.Build()
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Added:          pb.PolicyEventsAdded_builder{Id: id, Events: []*pb.PodEvent{oomEv}}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{Synced: pb.WatchEventsSynced_builder{}.Build()}.Build(),
		})
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() {
			t.Fatalf("Post-Synced pushed = %+v, want 1 OOM-backed recommendation", client.pushed)
		}

		// Tick 3: pending clear was retired, must push nothing.
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 3 pushed = %+v, want 0 after Synced retired pending clear", client.pushed)
		}
	})

	t.Run("transient_push_failure_for_valid_recommendation_retries_without_nil_clear", func(t *testing.T) {
		id := policyID("default", "prod", "lin-retry-no-clear")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("Deployment"), Name: new("web")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("qps")}.Build(),
			},
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("lin"),
					Recommender: new("linear"),
					Params:      map[string]string{"metric": "qps", "target": "10"},
				}.Build(),
			},
		}.Build()
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics:  initialPol.GetMetrics(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("lin"),
					Recommender: new("linear"),
					Params:      map[string]string{"metric": "qps", "target": "5"},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{initialPol},
			workload: &pb.Workload{},
			controlMetrics: pb.GetControlMetricsResponse_builder{
				ReadyReplicas:  new(int32(2)),
				ControlMetrics: pb.ControlMetrics_builder{Values: map[string]float64{"qps": 20}}.Build(),
			}.Build(),
		}
		e := newTestEngine(t, client,
			map[string]string{"linear": "Linear"},
			map[string]Recommender{"Linear": &linear.LinearRecommender{}},
		)

		// Tick 1: emits replicas=4.
		e.Tick(t.Context())
		if len(client.pushed) != 1 || client.pushed[0].GetRecommendation().GetReplicas() != 4 {
			t.Fatalf("Tick 1 pushed = %+v, want replicas=4", client.pushed)
		}

		// Tick 2: non-metric param edit (target 10 -> 5, valid recommendation replicas=8),
		// UpdateRecommenderState fails transiently. Must NOT emit nil clear!
		client.policies = []*pb.Policy{editedPol}
		client.pushErr = status.Error(codes.Unavailable, "transient push error")
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 pushed = %+v, want 0 due to transient push error", client.pushed)
		}

		// Tick 3: outage resolves on steady policy/workload -> retries and pushes replicas=8 (NEVER nil!).
		client.pushErr = nil
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() || client.pushed[0].GetRecommendation().GetReplicas() != 8 {
			t.Fatalf("Tick 3 pushed = %+v, want single retried recommendation replicas=8 (no nil clear)", client.pushed)
		}

		// Tick 4: settled -> pushes nothing.
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 4 pushed = %+v, want 0", client.pushed)
		}
	})

	t.Run("transient_get_control_metrics_error_on_metric_edit_defers_and_retries_without_nil_wipe", func(t *testing.T) {
		id := policyID("default", "prod", "cm-err-metric-edit")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"cpuHalfLife": "24h", "memoryHalfLife": "24h"},
				}.Build(),
			},
		}.Build()
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"cpuHalfLife": "12h", "memoryHalfLife": "24h"},
				}.Build(),
			},
		}.Build()
		workload := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name:       new("agent-1"),
					Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app")}.Build()},
				}.Build(),
			},
		}.Build()
		memOnlyCM := pb.GetControlMetricsResponse_builder{
			ReadyReplicas: new(int32(1)),
			RecommenderControlMetrics: map[string]*pb.ControlMetrics{
				"ds": pb.ControlMetrics_builder{
					LabelledMetrics: []*pb.LabelledControlMetrics{
						pb.LabelledControlMetrics_builder{
							Name:  new("memory"),
							Value: new(float64(128 * MiB)),
							Labels: []*pb.MetricLabel{
								pb.MetricLabel_builder{Key: new(label.Hostname), Value: new("node-1")}.Build(),
								pb.MetricLabel_builder{Key: new(label.Container), Value: new("app")}.Build(),
							},
						}.Build(),
					},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies:       []*pb.Policy{initialPol},
			workload:       workload,
			controlMetrics: memOnlyCM,
		}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)

		// Tick 1: emits initial memory recommendation.
		e.Tick(t.Context())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() {
			t.Fatalf("Tick 1 pushed = %+v, want initial recommendation", client.pushed)
		}

		// Tick 2: cpuHalfLife changes (memory stays valid on xas-server), GetControlMetrics hits transient Unavailable.
		// Must NOT wipe healthy memory recommendation with Recommendation: nil!
		client.policies = []*pb.Policy{editedPol}
		client.controlMetricsErr = status.Error(codes.Unavailable, "transient cm error")
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 (GetControlMetrics Unavailable) pushed = %+v, want 0 (must not wipe healthy recommendation)", client.pushed)
		}

		// Tick 3: outage resolves -> re-fetches ControlMetrics and pushes untouched memory recommendation (never nil!).
		client.controlMetricsErr = nil
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() || len(client.pushed[0].GetRecommendation().GetLabelledContainerResources()) != 1 {
			t.Fatalf("Tick 3 (after GetControlMetrics recovery) pushed = %+v, want 1 memory-backed recommendation", client.pushed)
		}

		// Tick 4: settled -> pushes nothing.
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 4 pushed = %+v, want 0", client.pushed)
		}
	})

	t.Run("transient_fetch_workload_error_on_metric_edit_preserves_active_oom_floor", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		id := policyID("default", "prod", "workload-err-oom-floor")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"cpuHalfLife": "24h"},
				}.Build(),
			},
		}.Build()
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"cpuHalfLife": "12h"},
				}.Build(),
			},
		}.Build()
		workload := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name:       new("agent-1"),
					Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app")}.Build()},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{initialPol},
			workload: workload,
		}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)
		e.clock = clk
		e.Tick(t.Context())

		oomEv := pb.PodEvent_builder{
			Id:        new("uid-1/app/oom/1"),
			Timestamp: timestamppb.New(clk.Now()),
			PodName:   new("agent-1"),
			NodeName:  new("node-1"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(256 * MiB)),
				ExitCode:                  new(int32(137)),
			}.Build(),
		}.Build()
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(time.Hour),
				Added:          pb.PolicyEventsAdded_builder{Id: id, Events: []*pb.PodEvent{oomEv}}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{Synced: pb.WatchEventsSynced_builder{}.Build()}.Build(),
		})

		// Tick 2: metric edit + transient GetWorkload failure -> must NOT wipe OOM floor with nil!
		client.policies = []*pb.Policy{editedPol}
		client.workloadErr = status.Error(codes.Unavailable, "transient workload error")
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 (GetWorkload down) pushed = %+v, want 0 (must preserve active OOM floor)", client.pushed)
		}

		// Tick 3: GetWorkload recovers -> re-evaluates active OOM floor cleanly with zero nil flicker!
		client.workloadErr = nil
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 || !client.pushed[0].HasRecommendation() || len(client.pushed[0].GetRecommendation().GetLabelledContainerResources()) != 1 {
			t.Fatalf("Tick 3 (after GetWorkload recovery) pushed = %+v, want 1 OOM-backed recommendation", client.pushed)
		}
	})

	t.Run("failed_non_nil_push_still_clears_stale_status_if_rec_becomes_nil_before_retry", func(t *testing.T) {
		clk := &clock.FakeClock{CurrentTime: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		id := policyID("default", "prod", "error-to-oom-expire-retry")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("DaemonSet"), Name: new("agent")}.Build()

		brokenPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
					Params:      map[string]string{"badParam": "1"},
				}.Build(),
			},
		}.Build()
		fixedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("ds"),
					Recommender: new("daemonset"),
				}.Build(),
			},
		}.Build()
		workload := pb.Workload_builder{
			Pods: []*pb.PodState{
				pb.PodState_builder{
					Name:       new("agent-1"),
					Containers: []*pb.ContainerState{pb.ContainerState_builder{Name: new("app")}.Build()},
				}.Build(),
			},
		}.Build()

		client := &recommendClient{
			policies: []*pb.Policy{brokenPol},
			workload: workload,
		}
		e := newTestEngine(t, client,
			map[string]string{"daemonset": "DaemonSet"},
			map[string]Recommender{"DaemonSet": &daemonset.Recommender{}},
		)
		e.clock = clk

		// Tick 1: broken config pushes validation error and marks clearReasonError.
		e.Tick(t.Context())
		if len(client.pushed) != 1 || !strings.Contains(client.pushed[0].GetRecommendation().GetMessage(), `unknown parameter "badParam"`) {
			t.Fatalf("Tick 1 pushed = %+v, want validation error", client.pushed)
		}

		// Record active OOM event that will expire shortly.
		oomEv := pb.PodEvent_builder{
			Id:        new("uid-1/app/oom/1"),
			Timestamp: timestamppb.New(clk.Now()),
			PodName:   new("agent-1"),
			NodeName:  new("node-1"),
			OomKilled: pb.OOMKilledEvent_builder{
				ContainerName:             new("app"),
				ContainerMemoryLimitBytes: new(int64(256 * MiB)),
				ExitCode:                  new(int32(137)),
			}.Build(),
		}.Build()
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{
				EventRetention: durationpb.New(5 * time.Minute),
				Added:          pb.PolicyEventsAdded_builder{Id: id, Events: []*pb.PodEvent{oomEv}}.Build(),
			}.Build(),
		})
		e.handleEventsUpdate(t.Context(), watchclient.EventWatchMessage{
			Msg: pb.WatchEventsResponse_builder{Synced: pb.WatchEventsSynced_builder{}.Build()}.Build(),
		})

		// Tick 2: policy fixed while OOM is active -> tries to push OOM recommendation,
		// hits transient pushErr -> pendingStatusClears MUST remain intact while retrying!
		client.policies = []*pb.Policy{fixedPol}
		client.pushErr = status.Error(codes.Unavailable, "transient push error")
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 pushed = %+v, want 0 during transient push error", client.pushed)
		}

		// Before Tick 3: OOM expires and workload scales to 0 (no metrics, no active OOMs).
		clk.Advance(10 * time.Minute)
		client.workload = &pb.Workload{}
		client.pushErr = nil
		client.pushed = nil

		// Tick 3: outage resolves -> recommender produces either "no slice control metrics available"
		// (replacing error) or nil (causing clearPendingStatuses to push Recommendation: nil);
		// in either case xas-server MUST receive a status update clearing the stale validation error!
		e.Tick(t.Context())
		if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "ds" {
			t.Fatalf("Tick 3 pushed = %+v, want 1 update clearing stale validation error for ds", client.pushed)
		}
		if strings.Contains(client.pushed[0].GetRecommendation().GetMessage(), "badParam") {
			t.Errorf("Tick 3 failed to clear stale validation error: %+v", client.pushed[0])
		}
	})

	t.Run("failed_non_nil_push_emits_nil_clear_when_retried_recommender_returns_nil", func(t *testing.T) {
		id := policyID("default", "prod", "rec-fail-then-nil")
		wlRef := pb.WorkloadRef_builder{Group: new("apps"), Version: new("v1"), Kind: new("Deployment"), Name: new("web")}.Build()

		initialPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics: []*pb.MetricDefinition{
				pb.MetricDefinition_builder{Name: new("qps")}.Build(),
			},
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("dyn"),
					Recommender: new("dyn-class"),
					Params:      map[string]string{"target": "10"},
				}.Build(),
			},
		}.Build()
		editedPol := pb.Policy_builder{
			Id:       id,
			Workload: wlRef,
			Metrics:  initialPol.GetMetrics(),
			Scaling: []*pb.RecommenderDefinition{
				pb.RecommenderDefinition_builder{
					Name:        new("dyn"),
					Recommender: new("dyn-class"),
					Params:      map[string]string{"target": "5"},
				}.Build(),
			},
		}.Build()

		var nextRec *pb.Recommendation
		dynRec := &dynamicTestRecommender{fn: func() *pb.Recommendation { return nextRec }}

		client := &recommendClient{
			policies: []*pb.Policy{initialPol},
			workload: &pb.Workload{},
			controlMetrics: pb.GetControlMetricsResponse_builder{
				ReadyReplicas:  new(int32(2)),
				ControlMetrics: pb.ControlMetrics_builder{Values: map[string]float64{"qps": 20}}.Build(),
			}.Build(),
		}
		e := newTestEngine(t, client,
			map[string]string{"dyn-class": "Dynamic"},
			map[string]Recommender{"Dynamic": dynRec},
		)

		// Tick 1: emits replicas=4.
		nextRec = pb.Recommendation_builder{Replicas: new(int32(4))}.Build()
		e.Tick(t.Context())
		if len(client.pushed) != 1 || client.pushed[0].GetRecommendation().GetReplicas() != 4 {
			t.Fatalf("Tick 1 pushed = %+v, want replicas=4", client.pushed)
		}

		// Tick 2: param changes 10 -> 5 (valid replicas=8), push fails transiently ->
		// pendingStatusClears MUST remain intact while pendingMetricReeval defers nil clear.
		nextRec = pb.Recommendation_builder{Replicas: new(int32(8))}.Build()
		client.policies = []*pb.Policy{editedPol}
		client.pushErr = status.Error(codes.Unavailable, "transient push error")
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 2 pushed = %+v, want 0 during transient push error", client.pushed)
		}

		// Tick 3: outage resolves, recommender now legitimately returns nil ->
		// pendingMetricReeval clears and clearPendingStatuses emits Recommendation: nil!
		nextRec = nil
		client.pushErr = nil
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 1 || client.pushed[0].GetRecommenderName() != "dyn" || client.pushed[0].HasRecommendation() {
			t.Fatalf("Tick 3 pushed = %+v, want single nil clear for dyn", client.pushed)
		}

		// Tick 4: settled -> pushes nothing.
		client.pushed = nil
		e.Tick(t.Context())
		if len(client.pushed) != 0 {
			t.Fatalf("Tick 4 pushed = %+v, want 0", client.pushed)
		}
	})
}

type dynamicTestRecommender struct {
	fn func() *pb.Recommendation
}

func (d *dynamicTestRecommender) Recommend(*pb.RecommenderDefinition, *pb.ControlMetrics, *pb.ControlMetrics, int32, *pb.Workload, *pb.WorkloadRef) *pb.Recommendation {
	return d.fn()
}
