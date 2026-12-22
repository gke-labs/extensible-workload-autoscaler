package internal

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"strings"
	"time"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/scale"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"google.golang.org/protobuf/proto"

	pb "github.com/gke-labs/extensible-workload-autoscaler/api/server/v1alpha"
	xasv1 "github.com/gke-labs/extensible-workload-autoscaler/api/xas/v1"
	"github.com/gke-labs/extensible-workload-autoscaler/cmd/controller/internal/watchclient"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/log/throttle"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/podutil"
	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
	clientset "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/clientset/versioned"
	informers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/informers/externalversions/xas/v1"
	listers "github.com/gke-labs/extensible-workload-autoscaler/pkg/client/listers/xas/v1"
)

const (
	xasFinalizer    = "xas.io/finalizer"
	recChanCapacity = 100
)

// policyIDOf returns the ID of p, scoped to this controller's cluster.
func (c *Controller) policyIDOf(p *xasv1.ScalingPolicy) policy.ID {
	return policy.ID{Cluster: c.clusterName, Namespace: p.Namespace, Name: p.Name}
}

// Config is the configuration the controller reads on each use, so that it
// picks up reloads.
type Config interface {
	// PollInterval is how often every policy is re-enqueued for a sync.
	PollInterval() time.Duration
}

type Controller struct {
	cfg                  Config
	kubeclientset        kubernetes.Interface
	xasclientset         clientset.Interface
	scaleClient          scale.ScalesGetter
	mapper               meta.RESTMapper
	policiesLister       listers.ScalingPolicyLister
	metricProviderLister listers.MetricProviderClassLister
	recommenderLister    listers.RecommenderClassLister
	nodeLister           corelisters.NodeLister
	policiesSynced       cache.InformerSynced
	nodesSynced          cache.InformerSynced
	workqueue            workqueue.TypedRateLimitingInterface[policy.ID]
	state                *State

	grpcConn   *grpc.ClientConn
	grpcClient pb.XASServerClient

	clusterName string
}

func NewController(
	cfg Config,
	kubeclientset kubernetes.Interface,
	xasclientset clientset.Interface,
	scaleClient scale.ScalesGetter,
	mapper meta.RESTMapper,
	policyInformer informers.ScalingPolicyInformer,
	metricProviderInformer informers.MetricProviderClassInformer,
	recommenderInformer informers.RecommenderClassInformer,
	nodeInformer coreinformers.NodeInformer,
	serverAddress string,
	clusterName string) *Controller {

	conn, err := grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		slog.Error("Failed to connect to xAS Server", log.ErrAttr(err))
		os.Exit(1)
	}
	client := pb.NewXASServerClient(conn)

	c := &Controller{
		cfg:                  cfg,
		kubeclientset:        kubeclientset,
		xasclientset:         xasclientset,
		scaleClient:          scaleClient,
		mapper:               mapper,
		policiesLister:       policyInformer.Lister(),
		metricProviderLister: metricProviderInformer.Lister(),
		recommenderLister:    recommenderInformer.Lister(),
		nodeLister:           nodeInformer.Lister(),
		policiesSynced:       policyInformer.Informer().HasSynced,
		nodesSynced:          nodeInformer.Informer().HasSynced,
		workqueue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[policy.ID](),
			workqueue.TypedRateLimitingQueueConfig[policy.ID]{Name: "ScalingPolicies"},
		),
		state:       NewState(),
		grpcConn:    conn,
		grpcClient:  client,
		clusterName: clusterName,
	}

	slog.Debug("Setting up event handlers")
	policyInformer.Informer().AddEventHandler(c.policyEventHandler())

	return c
}

func (c *Controller) Run(workers int, ctx context.Context) error {
	defer utilruntime.HandleCrash()
	defer c.workqueue.ShutDown()
	defer c.grpcConn.Close()

	ctx = log.CtxWithAttrs(ctx, log.ClusterAttr(c.clusterName))
	slog.InfoContext(ctx, "Starting xAS controller")

	if ok := cache.WaitForCacheSync(ctx.Done(), c.policiesSynced, c.nodesSynced); !ok {
		return fmt.Errorf("failed to wait for caches to sync")
	}

	slog.DebugContext(ctx, "Starting workers")
	for range workers {
		go wait.UntilWithContext(ctx, c.runWorker, time.Second)
	}

	// Start the recommendation stream and its consumer.
	recChan := make(chan *pb.ArbitratedRecommendationsEvent, recChanCapacity)
	recClient := watchclient.NewRecommendationsClient(c.grpcConn, c.clusterName)
	go recClient.Run(ctx, recChan)
	go c.handleRecommendations(ctx, recChan)

	// Start a poller loop to re-enqueue items periodically
	go c.runPoller(ctx)

	slog.DebugContext(ctx, "Started workers")
	<-ctx.Done()
	slog.InfoContext(ctx, "Shutting down xAS controller")
	return nil
}

// handleRecommendations consumes streamed recommendations and, for each one,
// actuates it on the target workload and updates the policy status.
func (c *Controller) handleRecommendations(ctx context.Context, ch <-chan *pb.ArbitratedRecommendationsEvent) {
	for {
		select {
		case <-ctx.Done():
			return
		case resp := <-ch:
			policyCtx := log.CtxWithAttrs(ctx, policy.LogAttr(policy.IDFromProto(resp.GetId())))
			if err := c.handleRecommendation(policyCtx, resp); err != nil && ctx.Err() == nil {
				log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
					ErrorContext(policyCtx, "Failed to handle streamed recommendation", log.ErrAttr(err))
			}
		}
	}
}

// handleRecommendation applies a single streamed recommendation: it resolves
// the policy and its target deployment, then runs actuate and updateStatus.
func (c *Controller) handleRecommendation(ctx context.Context, resp *pb.ArbitratedRecommendationsEvent) error {
	id := policy.IDFromProto(resp.GetId())

	policy, err := c.policiesLister.ScalingPolicies(id.Namespace).Get(id.Name)
	if err != nil {
		return fmt.Errorf("getting policy: %w", err)
	}
	if !policy.ObjectMeta.DeletionTimestamp.IsZero() {
		return nil // Policy is being deleted; nothing to actuate.
	}

	// The pod selector is cached by reconcilePolicy, which is the only writer.
	selector, ok := c.state.getSelector(id)
	if !ok {
		return fmt.Errorf("no cached selector for policy; it has not been reconciled yet")
	}

	target, err := c.getTargetState(ctx, policy)
	if err != nil {
		return err
	}

	// actuate and updateStatus operate on a ArbitratedRecommendation, which
	// carries the same payload as the streamed message minus the policy id.
	recResp := pb.ArbitratedRecommendation_builder{
		Recommendation: resp.GetRecommendation(),
		Explanation:    resp.GetExplanation(),
		MetricStatuses: resp.GetMetricStatuses(),
	}.Build()

	if recResp.HasRecommendation() {
		c.state.setRecommendation(id, recResp.GetRecommendation())
		if err := c.actuate(ctx, policy, target, selector, recResp.GetRecommendation()); err != nil {
			return fmt.Errorf("actuating: %w", err)
		}
	} else {
		c.state.setRecommendation(id, nil)
	}
	return c.updateStatus(ctx, policy, target, selector, recResp)
}

// targetState holds the selector and replica count of the workload targeted by
// a ScalingPolicy, plus its /scale subresource when the target supports it.
type targetState struct {
	name            string
	selector        string
	currentReplicas int32
	targetResource  schema.GroupResource
	scale           *autoscalingv1.Scale
}

func isDaemonSetRef(ref xasv1.CrossVersionObjectReference) bool {
	return ref.Kind == "DaemonSet" && (ref.APIVersion == "" || ref.APIVersion == "apps/v1")
}

// getTargetState fetches the selector and current replica count of the target
// workload. DaemonSets do not expose a /scale subresource, so they are read
// directly via the AppsV1 client.
func (c *Controller) getTargetState(ctx context.Context, policy *xasv1.ScalingPolicy) (*targetState, error) {
	ref := policy.Spec.ScaleTargetRef
	if isDaemonSetRef(ref) {
		ds, err := c.kubeclientset.AppsV1().DaemonSets(policy.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("getting DaemonSet %s: %w", ref.Name, err)
		}
		if ds.Spec.Selector == nil {
			return nil, fmt.Errorf("DaemonSet %s has no selector", ref.Name)
		}
		sel, err := metav1.LabelSelectorAsSelector(ds.Spec.Selector)
		if err != nil {
			return nil, fmt.Errorf("parsing selector for DaemonSet %s: %w", ref.Name, err)
		}
		return &targetState{
			name:            ds.Name,
			selector:        sel.String(),
			currentReplicas: ds.Status.DesiredNumberScheduled,
		}, nil
	}

	targetResource, err := c.scaleTargetResource(ref)
	if err != nil {
		return nil, fmt.Errorf("resolving scale target: %w", err)
	}
	sc, err := c.scaleClient.Scales(policy.Namespace).
		Get(ctx, targetResource, ref.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("getting scale for %s %s: %w", targetResource, ref.Name, err)
	}
	return &targetState{
		name:            sc.Name,
		selector:        sc.Status.Selector,
		currentReplicas: sc.Spec.Replicas,
		targetResource:  targetResource,
		scale:           sc,
	}, nil
}

// scaleTargetResource resolves a policy's scaleTargetRef (apiVersion + kind)
// to the GroupResource expected by the scale client, using API discovery.
// An empty apiVersion defaults to apps/v1 for backward compatibility.
func (c *Controller) scaleTargetResource(ref xasv1.CrossVersionObjectReference) (schema.GroupResource, error) {
	apiVersion := ref.APIVersion
	if apiVersion == "" {
		apiVersion = "apps/v1"
	}
	gv, err := schema.ParseGroupVersion(apiVersion)
	if err != nil {
		return schema.GroupResource{}, fmt.Errorf("invalid apiVersion %q: %w", apiVersion, err)
	}
	mapping, err := c.mapper.RESTMapping(schema.GroupKind{Group: gv.Group, Kind: ref.Kind}, gv.Version)
	if err != nil {
		return schema.GroupResource{}, fmt.Errorf("mapping %s/%s: %w", apiVersion, ref.Kind, err)
	}
	return mapping.Resource.GroupResource(), nil
}

func (c *Controller) runWorker(ctx context.Context) {
	for c.processNextWorkItem(ctx) {
	}
}

func (c *Controller) processNextWorkItem(ctx context.Context) bool {
	id, shutdown := c.workqueue.Get()
	if shutdown {
		return false
	}
	defer c.workqueue.Done(id)

	policyCtx := log.CtxWithAttrs(ctx, policy.LogAttr(id))
	if err := c.syncHandler(policyCtx, id); err != nil {
		if ctx.Err() != nil {
			return false
		}
		c.workqueue.AddRateLimited(id)
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
			ErrorContext(policyCtx, "Failed to sync policy, requeuing", log.ErrAttr(err))
		return true
	}
	c.workqueue.Forget(id)
	return true
}

func (c *Controller) syncHandler(ctx context.Context, id policy.ID) error {
	policy, err := c.policiesLister.ScalingPolicies(id.Namespace).Get(id.Name)
	if err != nil {
		if errors.IsNotFound(err) {
			return c.reconcileDelete(ctx, id)
		}
		return err
	}

	return c.reconcilePolicy(ctx, policy)
}

// validateReferences returns an error if a policy refers to unknown
// recommenders or metric providers.
func (c *Controller) validateReferences(p *xasv1.ScalingPolicy) error {
	for _, m := range p.Spec.Metrics {
		if _, err := c.metricProviderLister.Get(m.Provider); err != nil {
			return fmt.Errorf("metric provider class '%s' not found", m.Provider)
		}
	}
	for _, r := range p.Spec.Scaling {
		if _, err := c.recommenderLister.Get(r.Recommender); err != nil {
			return fmt.Errorf("recommender class '%s' not found in scaling", r.Recommender)
		}
	}
	return nil
}

func (c *Controller) reconcileDelete(ctx context.Context, id policy.ID) error {
	slog.InfoContext(ctx, "Policy deleted in K8s, syncing deletion to Server")
	c.state.delete(id)
	req := pb.DeletePolicyRequest_builder{
		Id: id.Proto(),
	}.Build()
	deleteCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err := c.grpcClient.DeletePolicy(deleteCtx, req)
	return err
}

func (c *Controller) reconcilePolicy(ctx context.Context, policy *xasv1.ScalingPolicy) error {
	// Check for deletion
	if !policy.ObjectMeta.DeletionTimestamp.IsZero() {
		// The object is being deleted
		if containsString(policy.ObjectMeta.Finalizers, xasFinalizer) {
			// our finalizer is present, so lets handle any external dependency
			if err := c.reconcileDelete(ctx, c.policyIDOf(policy)); err != nil {
				// if fail to delete the external dependency here, return with error
				// so that it can be retried
				return err
			}

			// remove our finalizer from the list and update it.
			policy.ObjectMeta.Finalizers = removeString(policy.ObjectMeta.Finalizers, xasFinalizer)
			if _, err := c.xasclientset.XASV1().ScalingPolicies(policy.Namespace).Update(ctx, policy, metav1.UpdateOptions{}); err != nil {
				return err
			}
		}
		return nil
	}

	// Add finalizer if missing
	if !containsString(policy.ObjectMeta.Finalizers, xasFinalizer) {
		policy.ObjectMeta.Finalizers = append(policy.ObjectMeta.Finalizers, xasFinalizer)
		if _, err := c.xasclientset.XASV1().ScalingPolicies(policy.Namespace).Update(ctx, policy, metav1.UpdateOptions{}); err != nil {
			return err
		}
	}

	// 0. Warn about unknown recommenders or metric providers.
	if err := c.validateReferences(policy); err != nil {
		// TODO: Update status with validation error condition
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
			WarnContext(ctx, "Validation failed for policy", log.ErrAttr(err))
		return nil // Do not retry until policy is updated
	}

	// 1. Get the target workload's selector and cache it.
	target, err := c.getTargetState(ctx, policy)
	if err != nil {
		return err
	}
	selector := target.selector
	c.state.setSelector(c.policyIDOf(policy), selector)

	// 2. Push Policy to Server
	if err := c.pushPolicy(ctx, policy, selector); err != nil {
		if ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
				ErrorContext(ctx, "Failed to push policy to xAS Server", log.ErrAttr(err))
		}
		return nil
	}

	// 3. Sync Workload State to Server
	if err := c.syncWorkload(ctx, policy, selector); err != nil {
		if ctx.Err() == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
				ErrorContext(ctx, "Failed to sync workload", log.ErrAttr(err))
		}
		return nil
	}
	return nil
}

// actuate applies a recommendation to the target workload and its pods:
// horizontal scaling via the /scale subresource, in-place vertical scaling via
// the pod /resize subresource, and the eviction fallback for infeasible
// resizes when configured by the policy.
func (c *Controller) actuate(ctx context.Context, policy *xasv1.ScalingPolicy, target *targetState, selector string, rec *pb.Recommendation) error {
	workloadRef := log.KRef(policy.Namespace, target.name)
	currentReplicas := target.currentReplicas
	slog.DebugContext(ctx, "Applying recommendation", "workload", workloadRef, "replicas", proto.ValueOrNil(rec.HasReplicas(), rec.GetReplicas), "currentReplicas", currentReplicas)

	// If there's a horizontal recommendation, and it differs from the workload's current value, actuate.
	if rec.HasReplicas() && currentReplicas != rec.GetReplicas() {
		if target.scale == nil {
			log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey, log.PolicyKey)).
				WarnContext(ctx, "Skipping horizontal scaling for target without /scale subresource", "workload", workloadRef, "kind", policy.Spec.ScaleTargetRef.Kind)
		} else {
			slog.InfoContext(ctx, "Scaling workload", "workload", workloadRef, "from", currentReplicas, "to", rec.GetReplicas())
			scaleCopy := target.scale.DeepCopy()
			scaleCopy.Spec.Replicas = rec.GetReplicas()
			if _, err := c.scaleClient.Scales(policy.Namespace).
				Update(ctx, target.targetResource, scaleCopy, metav1.UpdateOptions{}); err != nil {
				return err
			}
		}
	}

	c.actuateVertical(ctx, policy, selector, rec)

	return nil
}

// updateStatus populates the ScalingPolicy status from the target workload's
// state and the server's recommendation response, then persists it via
// UpdateStatus.
func (c *Controller) updateStatus(ctx context.Context, policy *xasv1.ScalingPolicy, target *targetState, selector string, resp *pb.ArbitratedRecommendation) error {
	rec := resp.GetRecommendation()
	policyCopy := policy.DeepCopy()
	policyCopy.Status.CurrentReplicas = target.currentReplicas
	if rec.HasReplicas() && target.scale != nil {
		policyCopy.Status.DesiredReplicas = rec.GetReplicas()
	} else {
		policyCopy.Status.DesiredReplicas = target.currentReplicas
	}
	policyCopy.Status.LastUpdated = time.Now().Format(time.RFC3339)
	policyCopy.Status.Selector = selector

	policyCopy.Status.Recommendations = make([]xasv1.RecommendationStatus, len(resp.GetExplanation()))
	for i, d := range resp.GetExplanation() {
		var wrr []xasv1.ResourceRecommendation
		for _, wr := range d.GetWorkloadResources() {
			if wr == nil {
				continue
			}
			wrr = append(wrr, xasv1.ResourceRecommendation{
				ContainerName: wr.GetContainerName(),
				Requests:      wr.GetRequests(),
				Limits:        wr.GetLimits(),
			})
		}

		var prr []xasv1.PodResourceRecommendation
		for _, pr := range d.GetPodResources() {
			if pr == nil {
				continue
			}
			rec := xasv1.PodResourceRecommendation{PodName: pr.GetPodName()}
			if cr := pr.GetContainerResources(); cr != nil {
				rec.Resources = &xasv1.ResourceRecommendation{
					ContainerName: cr.GetContainerName(),
					Requests:      cr.GetRequests(),
					Limits:        cr.GetLimits(),
				}
			}
			prr = append(prr, rec)
		}

		policyCopy.Status.Recommendations[i] = xasv1.RecommendationStatus{
			RecommenderName:   d.GetName(),
			Type:              d.GetType(),
			Mode:              d.GetMode(),
			Reason:            d.GetMessage(),
			Replicas:          proto.ValueOrNil(d.HasReplicas(), d.GetReplicas),
			WorkloadResources: wrr,
			PodResources:      prr,
		}
	}

	policyCopy.Status.MetricStatuses = make([]xasv1.MetricStatus, len(resp.GetMetricStatuses()))
	for i, ms := range resp.GetMetricStatuses() {
		policyCopy.Status.MetricStatuses[i] = xasv1.MetricStatus{
			Name:        ms.GetName(),
			LastUpdated: ms.GetTimestamp().AsTime().Format(time.RFC3339),
			Value:       fmt.Sprintf("%g", ms.GetValue()),
			Error:       ms.GetError(),
		}
	}

	_, err := c.xasclientset.XASV1().ScalingPolicies(policy.Namespace).UpdateStatus(ctx, policyCopy, metav1.UpdateOptions{})
	return err
}

func (c *Controller) pushPolicy(ctx context.Context, p *xasv1.ScalingPolicy, selector string) error {
	gv := p.Spec.ScaleTargetRef.APIVersion
	var group, version string
	if strings.Contains(gv, "/") {
		parts := strings.Split(gv, "/")
		group = parts[0]
		version = parts[1]
	} else {
		group = ""
		version = gv
	}

	var metrics []*pb.MetricDefinition
	for _, m := range p.Spec.Metrics {
		pm := pb.MetricDefinition_builder{
			Name:     new(m.Name),
			Provider: new(m.Provider),
			Params:   m.Params,
		}.Build()
		if m.Label != nil {
			pm.SetLabel(pb.LabelFiltering_builder{
				Filter: m.Label.Filter,
				Drop:   m.Label.Drop,
			}.Build())
		}
		if m.Eligibility != nil {
			e := pb.MetricDefinition_Eligibility_builder{
				StartupSamples: new(m.Eligibility.StartupSamples),
			}.Build()
			if m.Eligibility.StartupGracePeriod != nil {
				e.SetStartupGracePeriod(durationpb.New(m.Eligibility.StartupGracePeriod.Duration))
			}
			pm.SetEligibility(e)
		}

		if m.Aggregation != nil {
			agg := pb.Aggregation_builder{}.Build()
			if m.Aggregation.Temporal != nil {
				t := pb.TemporalAggregation_builder{
					Op: new(m.Aggregation.Temporal.Op),
				}.Build()
				if m.Aggregation.Temporal.Window.Duration != 0 {
					t.SetWindow(durationpb.New(m.Aggregation.Temporal.Window.Duration))
				}
				agg.SetTemporal(t)
			}
			if len(m.Aggregation.Series) > 0 {
				series := make([]*pb.SeriesAggregation, 0, len(m.Aggregation.Series))
				for _, s := range m.Aggregation.Series {
					series = append(series, pb.SeriesAggregation_builder{
						Op:    new(s.Op),
						Label: new(s.Label),
					}.Build())
				}
				agg.SetSeries(series)
			}
			pm.SetAggregation(agg)
		}

		metrics = append(metrics, pm)
	}

	var scaling []*pb.RecommenderDefinition
	for _, r := range p.Spec.Scaling {
		recType := ""
		if class, err := c.recommenderLister.Get(r.Recommender); err == nil {
			recType = class.Spec.Type
		}
		scaling = append(scaling, pb.RecommenderDefinition_builder{
			Recommender: new(r.Recommender),
			Name:        new(r.Name),
			Mode:        new(r.Mode),
			Params:      r.Params,
			Type:        new(recType),
		}.Build())
	}

	pushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	policyId := c.policyIDOf(p).Proto()
	getPoliciesReq := pb.GetPolicyRequest_builder{
		Id: policyId,
	}.Build()

	sp, err := c.grpcClient.GetPolicy(pushCtx, getPoliciesReq)
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("unable to get policy: %w", err)
	}
	pol := pb.Policy_builder{
		Id: policyId,
		Workload: pb.WorkloadRef_builder{
			Group:     new(group),
			Version:   new(version),
			Kind:      new(p.Spec.ScaleTargetRef.Kind),
			Name:      new(p.Spec.ScaleTargetRef.Name),
			Namespace: new(p.Namespace),
		}.Build(),
		Metrics:  metrics,
		Scaling:  scaling,
		Selector: new(selector),
	}.Build()
	if err == nil {
		if sp.HasEtag() {
			pol.SetEtag(sp.GetEtag())
		}
		pol.SetRecommenderMetrics(sp.GetRecommenderMetrics())
	}
	if p.Spec.Horizontal != nil {
		if p.Spec.Horizontal.MinReplicas != nil {
			pol.SetMinReplicas(*p.Spec.Horizontal.MinReplicas)
		} else {
			pol.SetMinReplicas(1)
		}
		pol.SetMaxReplicas(p.Spec.Horizontal.MaxReplicas)
	}

	if err == nil && proto.Equal(pol, sp) {
		return nil
	}

	updatePolicyRequest := pb.UpdatePolicyRequest_builder{
		Policy:       pol,
		AllowMissing: new(true),
	}.Build()

	_, err = c.grpcClient.UpdatePolicy(pushCtx, updatePolicyRequest)
	return err
}

// policyEventHandler returns the event handler of the ScalingPolicy informer:
// it enqueues a policy on add, delete, or updates that affect reconciliation,
// ignoring status-only updates and periodic resyncs.
func (c *Controller) policyEventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: c.enqueuePolicy,
		UpdateFunc: func(oldObj, newObj any) {
			oldPolicy, ok1 := oldObj.(*xasv1.ScalingPolicy)
			newPolicy, ok2 := newObj.(*xasv1.ScalingPolicy)
			if !ok1 || !ok2 || !policyEqual(oldPolicy, newPolicy) {
				c.enqueuePolicy(newObj)
			}
		},
		DeleteFunc: c.enqueuePolicy,
	}
}

// policyEqual checkss whether two ScalingPolicies are equal for reconciliation
// purposes (e.g. ignoring changes to the Status field).
func policyEqual(a, b *xasv1.ScalingPolicy) bool {
	return a.Generation == b.Generation &&
		a.DeletionTimestamp.Equal(b.DeletionTimestamp) &&
		equality.Semantic.DeepEqual(a.Spec, b.Spec)
}

func (c *Controller) enqueuePolicy(obj interface{}) {
	// Handle tombstones from the informer on missed deletes.
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	accessor, err := meta.Accessor(obj)
	if err != nil {
		log.OnceEvery(10*time.Minute).Error("Cannot enqueue object", "object", fmt.Sprintf("%T", obj), log.ErrAttr(err))
		return
	}
	c.workqueue.Add(policy.ID{Cluster: c.clusterName, Namespace: accessor.GetNamespace(), Name: accessor.GetName()})
}

// runPoller runs the poller now, then every PollInterval until ctx is done. It
// re-arms a timer after each run, rather than using a ticker, so that a
// reloaded interval takes effect.
func (c *Controller) runPoller(ctx context.Context) {
	c.poller(ctx)
	timer := time.NewTimer(c.cfg.PollInterval())
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			c.poller(ctx)
			timer.Reset(c.cfg.PollInterval())
		case <-ctx.Done():
			return
		}
	}
}

func (c *Controller) poller(ctx context.Context) {
	allPolicies, err := c.policiesLister.List(labels.Everything())
	if err != nil {
		log.OnceEvery(10*time.Minute, throttle.MatchAttrs(log.ClusterKey)).
			ErrorContext(ctx, "Failed to list policies", log.ErrAttr(err))
		return
	}

	for _, p := range allPolicies {
		c.workqueue.Add(c.policyIDOf(p))
	}
}

func (c *Controller) syncWorkload(ctx context.Context, policy *xasv1.ScalingPolicy, selector string) error {
	// 1. List Pods
	pods, err := c.kubeclientset.CoreV1().Pods(policy.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return err
	}

	// 2. Build PodStates
	var replicas []*pb.PodState
	for i := range pods.Items {
		replicas = append(replicas, buildPodState(&pods.Items[i]))
	}
	workload := pb.Workload_builder{
		Pods: replicas,
	}.Build()

	// 3. Send
	req := pb.UpdateWorkloadRequest_builder{
		Id:       c.policyIDOf(policy).Proto(),
		Workload: workload,
	}.Build()

	syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	_, err = c.grpcClient.UpdateWorkload(syncCtx, req)
	return err
}

// buildPodState reports the state of a pod, including the lifecycle facts the
// Server needs to decide whether the pod's metrics should be considered.
func buildPodState(pod *corev1.Pod) *pb.PodState {
	state := pb.PodState_builder{
		Name:       new(pod.Name),
		Phase:      new(string(pod.Status.Phase)),
		Containers: buildContainerStates(pod),
		Labels:     maps.Clone(pod.Labels),
	}.Build()
	if pod.Spec.Resources != nil {
		state.SetRequests(resourceListStrings(pod.Spec.Resources.Requests))
		state.SetLimits(resourceListStrings(pod.Spec.Resources.Limits))
	}
	if pod.DeletionTimestamp != nil {
		state.SetDeletionTimestamp(timestamppb.New(pod.DeletionTimestamp.Time))
	}
	if pod.Status.StartTime != nil {
		state.SetStartTime(timestamppb.New(pod.Status.StartTime.Time))
	}
	if cond := podutil.ReadyCondition(pod); cond != nil {
		state.SetIsReady(cond.Status == corev1.ConditionTrue)
		state.SetReadyLastTransitionTime(timestamppb.New(cond.LastTransitionTime.Time))
	}
	return state
}

// buildContainerStates reports the resource requests currently declared for each
// of the pod's containers. Requests are read from the pod spec.
func buildContainerStates(pod *corev1.Pod) []*pb.ContainerState {
	containers := make([]*pb.ContainerState, 0, len(pod.Spec.Containers))
	for _, container := range pod.Spec.Containers {
		state := pb.ContainerState_builder{
			Name:     new(container.Name),
			Requests: resourceListStrings(container.Resources.Requests),
			Limits:   resourceListStrings(container.Resources.Limits),
		}.Build()
		containers = append(containers, state)
	}
	return containers
}

// resourceListStrings returns the quantities of the list as strings, or nil
// if the list is empty.
func resourceListStrings(list corev1.ResourceList) map[string]string {
	if len(list) == 0 {
		return nil
	}
	out := make(map[string]string, len(list))
	for name, quantity := range list {
		out[string(name)] = quantity.String()
	}
	return out
}

func containsString(slice []string, s string) bool {
	for _, item := range slice {
		if item == s {
			return true
		}
	}
	return false
}

func removeString(slice []string, s string) []string {
	var result []string
	for _, item := range slice {
		if item == s {
			continue
		}
		result = append(result, item)
	}
	return result
}
