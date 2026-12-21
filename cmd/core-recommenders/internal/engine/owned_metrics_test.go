package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/durationpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/core-recommenders/internal/perpodvertical"
	listers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

// fakeXASServerClient records the policy updates the engine pushes. Only
// UpdatePolicy is exercised here; the embedded interface makes the other
// methods panic if they are ever called.
type fakeXASServerClient struct {
	pb.XASServerClient
	requests []*pb.UpdatePolicyRequest
	err      error
	// etag, when set, is the ETag the fake Server puts on the returned policy,
	// like the real Server does after a successful write.
	etag string
}

func (c *fakeXASServerClient) UpdatePolicy(_ context.Context, req *pb.UpdatePolicyRequest, _ ...grpc.CallOption) (*pb.Policy, error) {
	c.requests = append(c.requests, proto.Clone(req).(*pb.UpdatePolicyRequest))
	if c.err != nil {
		return nil, c.err
	}
	resp := proto.Clone(req.GetPolicy()).(*pb.Policy)
	if c.etag != "" {
		resp.SetEtag(c.etag)
	}
	return resp, nil
}

// owningRecommender owns the metrics declared for each recommender instance
// name it knows about, or fails with the error declared for it.
type owningRecommender struct {
	metrics map[string][]*pb.MetricDefinition
	errs    map[string]error
	// gotPolicyMetrics records the policy-wide metrics passed to OwnedMetrics.
	gotPolicyMetrics []*pb.MetricDefinition
	gotWorkloadRef   *pb.WorkloadRef
}

func (r *owningRecommender) Recommend(*pb.RecommenderDefinition, *pb.ControlMetrics, *pb.ControlMetrics, int32, *pb.Workload, *pb.WorkloadRef) *pb.Recommendation {
	return nil
}

func (r *owningRecommender) OwnedMetrics(def *pb.RecommenderDefinition, policyMetrics []*pb.MetricDefinition, workloadRef *pb.WorkloadRef) ([]*pb.MetricDefinition, error) {
	r.gotPolicyMetrics = policyMetrics
	r.gotWorkloadRef = workloadRef
	if err := r.errs[def.GetName()]; err != nil {
		return nil, err
	}
	return r.metrics[def.GetName()], nil
}

// plainRecommender does not own any metric.
type plainRecommender struct{}

func (plainRecommender) Recommend(*pb.RecommenderDefinition, *pb.ControlMetrics, *pb.ControlMetrics, int32, *pb.Workload, *pb.WorkloadRef) *pb.Recommendation {
	return nil
}

// newTestEngine builds an engine backed by fakes. classes maps the name of a
// RecommenderClass to its type, recommenders maps a type to its implementation.
func newTestEngine(t *testing.T, client pb.XASServerClient, classes map[string]string, recommenders map[string]Recommender) *Engine {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for name, typ := range classes {
		if err := indexer.Add(&xasv1.RecommenderClass{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       xasv1.RecommenderClassSpec{Type: typ},
		}); err != nil {
			t.Fatalf("Failed to seed the RecommenderClass %q: %v", name, err)
		}
	}
	return &Engine{
		client:                 client,
		state:                  make(State),
		recommenderClassLister: listers.NewRecommenderClassLister(indexer),
		recommenders:           recommenders,
		clusterName:            "default",
	}
}

func cpuMetric(owner string) *pb.MetricDefinition {
	return pb.MetricDefinition_builder{
		Name:        new("cpu"),
		Owner:       new(owner),
		Aggregation: pb.Aggregation_builder{Series: []*pb.SeriesAggregation{pb.SeriesAggregation_builder{Op: new("Max")}.Build()}}.Build(),
	}.Build()
}

func memoryMetric(owner string) *pb.MetricDefinition {
	return pb.MetricDefinition_builder{
		Name:        new("memory"),
		Owner:       new(owner),
		Aggregation: pb.Aggregation_builder{Series: []*pb.SeriesAggregation{pb.SeriesAggregation_builder{Op: new("Max")}.Build()}}.Build(),
	}.Build()
}

func TestSyncRecommenderMetrics(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	// "vpa" is backed by a recommender that owns metrics, "hpa" by one that does
	// not, and "custom" by a class this engine does not know about.
	classes := map[string]string{"owning-class": "Owning", "plain-class": "Plain", "third-party-class": "ThirdParty"}
	scaling := []*pb.RecommenderDefinition{
		pb.RecommenderDefinition_builder{Name: new("vpa"), Recommender: new("owning-class")}.Build(),
		pb.RecommenderDefinition_builder{Name: new("hpa"), Recommender: new("plain-class")}.Build(),
		pb.RecommenderDefinition_builder{Name: new("custom"), Recommender: new("third-party-class")}.Build(),
		pb.RecommenderDefinition_builder{Name: new("ghost"), Recommender: new("missing-class")}.Build(),
	}

	tests := []struct {
		name string
		// owned is what the owning recommender claims, keyed by recommender name.
		owned     map[string][]*pb.MetricDefinition
		policy    *pb.Policy
		clientErr error
		// serverEtag is the ETag the fake Server puts on the policy it returns.
		serverEtag   string
		wantRequests []*pb.UpdatePolicyRequest
		wantPolicy   *pb.Policy
	}{
		{
			name:   "Registers the metrics of an owner on a policy that has none",
			owned:  map[string][]*pb.MetricDefinition{"vpa": {cpuMetric("vpa")}},
			policy: pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
					"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
				}}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
			}}.Build(),
		},
		{
			name:  "Updates the metrics already registered",
			owned: map[string][]*pb.MetricDefinition{"vpa": {cpuMetric("vpa"), memoryMetric("vpa")}},
			policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
			}}.Build(),
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
					"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa"), memoryMetric("vpa")}}.Build(),
				}}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa"), memoryMetric("vpa")}}.Build(),
			}}.Build(),
		},
		{
			name:  "No update when the metrics are already registered",
			owned: map[string][]*pb.MetricDefinition{"vpa": {cpuMetric("vpa")}},
			policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
			}}.Build(),
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
			}}.Build(),
		},
		{
			name:       "No update when no recommender owns metrics",
			owned:      nil,
			policy:     pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
		},
		{
			name:  "Entries owned by other writers are left untouched",
			owned: map[string][]*pb.MetricDefinition{"vpa": {cpuMetric("vpa")}},
			policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				// Registered by another binary: sent back unchanged.
				"custom": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("custom")}}.Build(),
			}}.Build(),
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
					"vpa":    pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
					"custom": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("custom")}}.Build(),
				}}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa":    pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
				"custom": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("custom")}}.Build(),
			}}.Build(),
		},
		{
			name:  "The entry of an owner that no longer needs metrics is deleted",
			owned: nil,
			policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa":    pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
				"custom": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("custom")}}.Build(),
			}}.Build(),
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
					"custom": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("custom")}}.Build(),
				}}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"custom": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("custom")}}.Build(),
			}}.Build(),
		},
		{
			name:  "An empty entry left by an earlier version is deleted",
			owned: nil,
			policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": {},
			}}.Build(),
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
		},
		{
			name: "Stamps the owner on the returned metrics",
			owned: map[string][]*pb.MetricDefinition{"vpa": {
				pb.MetricDefinition_builder{Name: new("cpu"), Aggregation: pb.Aggregation_builder{Series: []*pb.SeriesAggregation{pb.SeriesAggregation_builder{Op: new("Max")}.Build()}}.Build()}.Build(),
				pb.MetricDefinition_builder{Name: new("memory"), Owner: new("someone-else"), Aggregation: pb.Aggregation_builder{Series: []*pb.SeriesAggregation{pb.SeriesAggregation_builder{Op: new("Max")}.Build()}}.Build()}.Build(),
			}},
			policy: pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
					"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa"), memoryMetric("vpa")}}.Build(),
				}}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa"), memoryMetric("vpa")}}.Build(),
			}}.Build(),
		},
		{
			name:       "Sends the listed ETag and returns the policy with the new one",
			owned:      map[string][]*pb.MetricDefinition{"vpa": {cpuMetric("vpa")}},
			policy:     pb.Policy_builder{Id: id, Scaling: scaling, Etag: new("listed")}.Build(),
			serverEtag: "after-write",
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling, Etag: new("listed"), RecommenderMetrics: map[string]*pb.MetricDefinitionList{
					"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
				}}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling, Etag: new("after-write"), RecommenderMetrics: map[string]*pb.MetricDefinitionList{
				"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
			}}.Build(),
		},
		{
			name:      "A failed update leaves the policy alone",
			owned:     map[string][]*pb.MetricDefinition{"vpa": {cpuMetric("vpa")}},
			policy:    pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
			clientErr: errors.New("server unavailable"),
			wantRequests: []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
				Policy: pb.Policy_builder{Id: id, Scaling: scaling, RecommenderMetrics: map[string]*pb.MetricDefinitionList{
					"vpa": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa")}}.Build(),
				}}.Build(),
			}.Build()},
			wantPolicy: pb.Policy_builder{Id: id, Scaling: scaling}.Build(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &fakeXASServerClient{err: tc.clientErr, etag: tc.serverEtag}
			e := newTestEngine(t, client, classes, map[string]Recommender{
				"Owning": &owningRecommender{metrics: tc.owned},
				"Plain":  plainRecommender{},
			})

			got, err := e.syncRecommenderMetrics(tc.policy)
			if err != nil {
				t.Errorf("syncRecommenderMetrics() error = %v, want nil", err)
			}

			if diff := cmp.Diff(tc.wantRequests, client.requests, protocmp.Transform(), protocmp.IgnoreDefaultScalars(), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("UpdatePolicy requests mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantPolicy, got, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
				t.Errorf("syncRecommenderMetrics() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestSyncRecommenderMetricsKeepsUpToDateEntries checks that when only one
// recommender's metrics changed, the entries of the other recommenders the
// engine manages are sent back as they were, not dropped or rewritten.
func TestSyncRecommenderMetricsKeepsUpToDateEntries(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	client := &fakeXASServerClient{}
	e := newTestEngine(t, client,
		map[string]string{"owning-class": "Owning"},
		map[string]Recommender{"Owning": &owningRecommender{metrics: map[string][]*pb.MetricDefinition{
			"vpa":  {cpuMetric("vpa"), memoryMetric("vpa")},
			"vpa2": {cpuMetric("vpa2")},
		}}},
	)

	pol := pb.Policy_builder{
		Id: id,
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("vpa"), Recommender: new("owning-class")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("vpa2"), Recommender: new("owning-class")}.Build(),
		},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			// Already up to date.
			"vpa2": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa2")}}.Build(),
		},
	}.Build()

	got, _ := e.syncRecommenderMetrics(pol)

	wantRequests := []*pb.UpdatePolicyRequest{pb.UpdatePolicyRequest_builder{
		Policy: pb.Policy_builder{Id: id, Scaling: pol.GetScaling(), RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"vpa":  pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa"), memoryMetric("vpa")}}.Build(),
			"vpa2": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa2")}}.Build(),
		}}.Build(),
	}.Build()}
	if diff := cmp.Diff(wantRequests, client.requests, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("UpdatePolicy requests mismatch (-want +got):\n%s", diff)
	}

	wantMetrics := map[string]*pb.MetricDefinitionList{
		"vpa":  pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa"), memoryMetric("vpa")}}.Build(),
		"vpa2": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("vpa2")}}.Build(),
	}
	if diff := cmp.Diff(wantMetrics, got.GetRecommenderMetrics(), protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("RecommenderMetrics mismatch (-want +got):\n%s", diff)
	}
}

// TestSyncRecommenderMetricsDoesNotMutateInput makes sure the policy the Server
// returned is not modified in place: the caller keeps using it if the update
// fails.
func TestSyncRecommenderMetricsDoesNotMutateInput(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	client := &fakeXASServerClient{}
	e := newTestEngine(t, client,
		map[string]string{"owning-class": "Owning"},
		map[string]Recommender{"Owning": &owningRecommender{metrics: map[string][]*pb.MetricDefinition{
			"vpa": {cpuMetric("vpa")},
		}}},
	)

	pol := pb.Policy_builder{
		Id:      id,
		Scaling: []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("vpa"), Recommender: new("owning-class")}.Build()},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"custom": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("custom")}}.Build(),
		},
	}.Build()
	before := proto.Clone(pol).(*pb.Policy)

	e.syncRecommenderMetrics(pol)

	if diff := cmp.Diff(before, pol, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("syncRecommenderMetrics() modified its input (-before +after):\n%s", diff)
	}
}

// TestSyncRecommenderMetricsPassesPolicyMetrics checks that OwnedMetrics gets
// the policy-wide metrics and workloadRef.
func TestSyncRecommenderMetricsPassesPolicyMetrics(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	wlRef := pb.WorkloadRef_builder{Kind: new("DaemonSet"), Name: new("agent")}.Build()
	rec := &owningRecommender{}
	e := newTestEngine(t, &fakeXASServerClient{}, map[string]string{"owning-class": "Owning"}, map[string]Recommender{"Owning": rec})
	policyMetrics := []*pb.MetricDefinition{cpuMetric("")}
	pol := pb.Policy_builder{
		Id:       id,
		Workload: wlRef,
		Metrics:  policyMetrics,
		Scaling:  []*pb.RecommenderDefinition{pb.RecommenderDefinition_builder{Name: new("vpa"), Recommender: new("owning-class")}.Build()},
	}.Build()

	e.syncRecommenderMetrics(pol)

	if diff := cmp.Diff(policyMetrics, rec.gotPolicyMetrics, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("OwnedMetrics() policy metrics mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(wlRef, rec.gotWorkloadRef, protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("OwnedMetrics() workloadRef mismatch (-want +got):\n%s", diff)
	}
}

// TestSyncRecommenderMetricsConfigError checks that the OwnedMetrics errors of
// every misconfigured recommender are returned, joined, and that the metrics
// they owned are dropped while those of the valid recommenders are kept.
func TestSyncRecommenderMetricsConfigError(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("web")}.Build()
	client := &fakeXASServerClient{}
	badErr := errors.New("cpu-metric \"gauge\" is not a decaying distribution")
	worseErr := errors.New("memory-metric \"mem\" is not defined in the policy metrics")
	e := newTestEngine(t, client,
		map[string]string{"owning-class": "Owning"},
		map[string]Recommender{"Owning": &owningRecommender{
			metrics: map[string][]*pb.MetricDefinition{"ok": {cpuMetric("ok")}},
			errs:    map[string]error{"bad": badErr, "worse": worseErr},
		}},
	)
	pol := pb.Policy_builder{
		Id: id,
		Scaling: []*pb.RecommenderDefinition{
			pb.RecommenderDefinition_builder{Name: new("ok"), Recommender: new("owning-class")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("bad"), Recommender: new("owning-class")}.Build(),
			pb.RecommenderDefinition_builder{Name: new("worse"), Recommender: new("owning-class")}.Build(),
		},
		RecommenderMetrics: map[string]*pb.MetricDefinitionList{
			"bad":   pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("bad")}}.Build(),
			"worse": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{memoryMetric("worse")}}.Build(),
		},
	}.Build()

	got, err := e.syncRecommenderMetrics(pol)

	for _, want := range []error{badErr, worseErr} {
		if !errors.Is(err, want) {
			t.Errorf("syncRecommenderMetrics() error = %v, want it to wrap %q", err, want)
		}
	}
	want := map[string]*pb.MetricDefinitionList{"ok": pb.MetricDefinitionList_builder{Definitions: []*pb.MetricDefinition{cpuMetric("ok")}}.Build()}
	if diff := cmp.Diff(want, got.GetRecommenderMetrics(), protocmp.Transform(), protocmp.IgnoreDefaultScalars()); diff != "" {
		t.Errorf("RecommenderMetrics mismatch (-want +got):\n%s", diff)
	}
}

func TestSyncRecommenderMetricsPerPodVerticalRejectsNonDecaying(t *testing.T) {
	id := pb.PolicyId_builder{ClusterName: new("default"), Namespace: new("prod"), Name: new("api")}.Build()
	tests := []struct {
		name   string
		metric *pb.MetricDefinition
	}{
		{
			name: "non_decaying_aggregation_metric_rejected",
			metric: pb.MetricDefinition_builder{
				Name: new("pod_cpu_custom"),
				Aggregation: pb.Aggregation_builder{
					Temporal: pb.TemporalAggregation_builder{Op: new("Max"), Window: durationpb.New(time.Minute)}.Build(),
				}.Build(),
			}.Build(),
		},
		{
			name: "rate_metric_rejected",
			metric: pb.MetricDefinition_builder{
				Name:  new("pod_cpu_custom"),
				Scope: new("PodContainer"),
				Rate:  pb.Rate_builder{Window: durationpb.New(time.Minute)}.Build(),
			}.Build(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEngine(t, &fakeXASServerClient{},
				map[string]string{"ppv-class": "PerPodVertical"},
				map[string]Recommender{"PerPodVertical": &perpodvertical.PerPodVerticalRecommender{}},
			)
			pol := pb.Policy_builder{
				Id:       id,
				Workload: pb.WorkloadRef_builder{Kind: new("Deployment"), Name: new("api")}.Build(),
				Metrics:  []*pb.MetricDefinition{tc.metric},
				Scaling: []*pb.RecommenderDefinition{
					pb.RecommenderDefinition_builder{
						Name:        new("ppv"),
						Recommender: new("ppv-class"),
						Params:      map[string]string{"container": "app", "cpu-metric": "pod_cpu_custom"},
					}.Build(),
				},
			}.Build()

			_, err := e.syncRecommenderMetrics(pol)
			if err == nil || !strings.Contains(err.Error(), `"pod_cpu_custom" must use a DecayingDistribution temporal aggregation`) {
				t.Fatalf("syncRecommenderMetrics() error = %v, want substring %q", err, `"pod_cpu_custom" must use a DecayingDistribution temporal aggregation`)
			}
		})
	}
}
