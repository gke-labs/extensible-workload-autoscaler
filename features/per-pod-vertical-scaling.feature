Feature: Per-pod vertical scaling
  Workloads with uneven load across pods (such as StatefulSets, DaemonSets, and
  Deployments) need each pod sized independently rather than forcing every pod
  to share a single resource template.

  Recommenders size each slice using decaying histograms so recent usage carries
  more weight than older samples while retaining history across pod churn, and
  emit label-keyed recommendations alongside a workload-wide maximum fallback.
  The server exposes and arbitrates active labelled entries, while the controller
  selects matching entries per pod, attempts an in-place resize first, and—when
  inPlaceFallback is EvictOnFailure—evicts failed or pending pods so a mutating
  admission webhook can apply resources to their replacements.

  Rule: Recommenders emit labelled per-pod recommendations with a fallback
    Even when per-pod recommendations are produced, a workload-wide fallback
    equal to the maximum per resource across pods is supplied for unmatched
    pods.

    Example: StatefulSet recommender keys per-pod sizing by pod name
      Given StatefulSet "cache" has pods with uneven CPU usage:
        | pod     | container | cpuUsage |
        | cache-0 | redis     | 800m     |
        | cache-1 | redis     | 150m     |
      When the per-pod vertical recommender evaluates StatefulSet "cache"
      Then it should emit labelled resources keyed by "xas.dev/pod":
        | value   | container |
        | cache-0 | redis     |
        | cache-1 | redis     |
      And the "cache-0" CPU request should exceed the "cache-1" CPU request
      And it should emit a workload fallback recommendation for "redis"

    Example: DaemonSet recommender keys per-pod sizing by node hostname
      Given DaemonSet "log-agent" runs on nodes with uneven CPU usage:
        | pod             | node        | container | cpuUsage |
        | log-agent-7k2p9 | worker-east | fluentbit | 600m     |
        | log-agent-9m4q1 | worker-west | fluentbit | 120m     |
      When the per-pod vertical recommender evaluates DaemonSet "log-agent"
      Then it should emit labelled resources keyed by "kubernetes.io/hostname":
        | value       | container |
        | worker-east | fluentbit |
        | worker-west | fluentbit |
      And the "worker-east" CPU request should exceed the "worker-west" CPU request
      And it should emit a workload fallback recommendation for "fluentbit"

    Example: Deployment recommender can key per-pod sizing by a node label
      Given Deployment "infer" slices per-pod sizing by node label "gpu-tier"
      And Deployment "infer" runs on nodes with uneven CPU usage:
        | pod        | node  | nodeLabel     | container | cpuUsage |
        | infer-a1b2 | gpu-1 | gpu-tier=a100 | server    | 900m     |
        | infer-c3d4 | gpu-2 | gpu-tier=t4   | server    | 300m     |
      When the per-pod vertical recommender evaluates Deployment "infer"
      Then it should emit labelled resources keyed by "gpu-tier":
        | value | container |
        | a100  | server    |
        | t4    | server    |
      And the "a100" CPU request should exceed the "t4" CPU request
      And it should emit a workload fallback recommendation for "server"

    Example: Workload fallback takes the maximum per resource across pods
      Given StatefulSet "cache" has pods with uneven CPU and memory usage:
        | pod     | container | cpuUsage | memoryUsage |
        | cache-0 | redis     | 800m     | 256Mi       |
        | cache-1 | redis     | 200m     | 512Mi       |
      When the per-pod vertical recommender evaluates StatefulSet "cache"
      Then the fallback CPU for "redis" should match "cache-0"
      And the fallback memory for "redis" should match "cache-1"

  Rule: Per-pod sizing requires slice-keyed decaying histograms
    Without explicit metrics, per-pod-vertical defaults to decaying histograms
    with startupSamples enabled, sliced by the target label. Custom metrics must
    also be decaying distributions, and pod-level sizing combines container
    usage before sampling.

    Scenario Outline: ScalingPolicy defaults to slice-keyed decaying histograms
      Given <kind> "<workload>" uses per-pod-vertical without custom metrics:
        | container   | labelKey   |
        | <container> | <labelKey> |
      When the ScalingPolicy for "<workload>" is reconciled
      Then xAS should track CPU and memory decaying distributions
      And those distributions should include startupSamples
      And those distributions should slice by "<sliceLabel>"

      Examples:
        | kind        | workload  | container | labelKey | sliceLabel             |
        | StatefulSet | cache     | redis     | (none)   | xas.dev/pod            |
        | DaemonSet   | log-agent | fluentbit | (none)   | kubernetes.io/hostname |
        | Deployment  | infer     | server    | gpu-tier | gpu-tier               |

    Scenario Outline: Recommender rejects non-decaying custom metrics
      Given Deployment "api" defines a <metricType> metric "pod_cpu_custom":
        | scope        |
        | PodContainer |
      And "api" configures per-pod-vertical with cpu-metric "pod_cpu_custom"
      When the ScalingPolicy for "api" is evaluated
      Then "api" should report that "pod_cpu_custom" must be a decayingDistribution

      Examples:
        | metricType |
        | gauge      |
        | rate       |

    Example: Pod-level sizing combines container usage before sampling
      Given StatefulSet "worker" uses per-pod-vertical with resourceLevel "Pod"
      And pod "worker-0" reported staggered container CPU bursts:
        | window       | appUsage | sidecarUsage |
        | 2m to 1m ago | 800m     | 100m         |
        | last 1m      | 100m     | 800m         |
      When the per-pod vertical recommender evaluates StatefulSet "worker"
      Then the "worker-0" pod-level CPU request should be at least "900m"
      And the "worker-0" pod-level CPU request should stay below "1200m"

  Rule: Slice decaying histograms weight recent usage higher and survive pod churn
    With a 24h half-life and 10m slice retention, older usage decays gradually
    as newer samples arrive, and slice histograms stay intact across pod
    evictions, replacements, and node reschedules.

    Example: Recent high load retains weight after one half-life
      Given StatefulSet "cache" uses a "24h" half-life and "p90" percentile
      And pod "cache-0" container "redis" reported periodic CPU usage:
        | window         | cpuUsage |
        | 48h to 24h ago | 900m     |
        | last 24h       | 200m     |
      When the per-pod vertical recommender evaluates StatefulSet "cache"
      Then the "cache-0" CPU request for "redis" should exceed "800m"

    Example: Old high load decays once newer samples dominate after four half-lives
      Given StatefulSet "cache" uses a "24h" half-life and "p90" percentile
      And pod "cache-0" container "redis" reported periodic CPU usage:
        | window          | cpuUsage |
        | 120h to 96h ago | 900m     |
        | last 96h        | 200m     |
      When the per-pod vertical recommender evaluates StatefulSet "cache"
      Then the "cache-0" CPU request for "redis" should be below "400m"

    Example: Replacement DaemonSet pod inherits its node's decaying history
      Given DaemonSet "log-agent" has container "fluentbit" on node "worker-east"
      And "worker-east" observed pod lifecycle and CPU usage:
        | pod             | duration | cpuUsage | outcome                    |
        | log-agent-7k2p9 | 1h       | 800m     | evicted under EvictOnFailure |
        | log-agent-4p8r2 | 1m       | 150m     | running 2m after eviction  |
      When the per-pod vertical recommender evaluates DaemonSet "log-agent"
      Then the "worker-east" CPU request for "fluentbit" should be at least "800m"

    Example: Node-labelled slice retains history across replacement on another node
      Given nodes "gpu-1" and "gpu-3" carry label "gpu-tier=a100"
      And Deployment "infer" slices "server" sizing by node label "gpu-tier"
      And "a100" nodes observed pod lifecycle and CPU usage:
        | pod        | node  | duration | cpuUsage | outcome                    |
        | infer-a1b2 | gpu-1 | 1h       | 900m     | evicted under EvictOnFailure |
        | infer-x9y8 | gpu-3 | 1m       | 200m     | running 2m after eviction  |
      When the per-pod vertical recommender evaluates Deployment "infer"
      Then the "a100" CPU request for "server" should be at least "900m"

    Example: StatefulSet pod retains decaying history after moving to another node
      Given pod "cache-0" of StatefulSet "cache" runs container "redis"
      And "cache-0" observed node lifecycle and CPU usage:
        | node   | duration | cpuUsage | outcome                    |
        | node-a | 1h       | 800m     | evicted under EvictOnFailure |
        | node-b | 15m      | 150m     | running 2m after eviction  |
      When the per-pod vertical recommender evaluates StatefulSet "cache"
      Then the "cache-0" CPU request for "redis" should be at least "800m"

  Rule: Server arbitrates labelled recommendations across active recommenders
    Active recommenders are merged by label key, label value, and container,
    taking the maximum per resource. DryRun recommenders are excluded from the
    arbitrated output while remaining visible in RecommenderStatus.

    Example: Active recommenders merge matching labelled entries by maximum
      Given ScalingPolicy "cache-vpa" has active recommender "cpu-ppv"
      And ScalingPolicy "cache-vpa" has active recommender "mem-ppv"
      And recommender "cpu-ppv" reports labelled resources for "cache-vpa":
        | key         | value   | container | cpuRequest | memoryRequest |
        | xas.dev/pod | cache-0 | redis     | 500m       | 256Mi         |
      And recommender "mem-ppv" reports labelled resources for "cache-vpa":
        | key         | value   | container | cpuRequest | memoryRequest |
        | xas.dev/pod | cache-0 | redis     | 300m       | 512Mi         |
      When xas-server arbitrates recommendations for "cache-vpa"
      Then the arbitrated labelled resources for "cache-vpa" should include:
        | key         | value   | container | cpuRequest | memoryRequest |
        | xas.dev/pod | cache-0 | redis     | 500m       | 512Mi         |

    Example: DryRun recommender is excluded from arbitration but kept in status
      Given ScalingPolicy "cache-vpa" has active recommender "cpu-ppv"
      And ScalingPolicy "cache-vpa" has DryRun recommender "burst-ppv"
      And recommender "cpu-ppv" reports labelled resources for "cache-vpa":
        | key         | value   | container | cpuRequest |
        | xas.dev/pod | cache-0 | redis     | 300m       |
      And recommender "burst-ppv" reports labelled resources for "cache-vpa":
        | key         | value   | container | cpuRequest |
        | xas.dev/pod | cache-0 | redis     | 900m       |
      When xas-server arbitrates recommendations for "cache-vpa"
      Then the arbitrated labelled resources for "cache-vpa" should include:
        | key         | value   | container | cpuRequest |
        | xas.dev/pod | cache-0 | redis     | 300m       |
      And status for "burst-ppv" should still report "900m" CPU for "cache-0"

  Rule: Resource precedence is labelled, then deprecated, then workload
    For each pod, matching labelled container resources take priority over
    matching deprecated pod container resources, which in turn take priority
    over workload resources.

    Example: Labelled entry overrides deprecated pod entry for the same pod
      Given Deployment "billing" has pod "billing-abc" running container "api"
      And the recommendation for "billing" includes:
        | source     | key         | value       | container | cpuRequest |
        | labelled   | xas.dev/pod | billing-abc | api       | 400m       |
        | deprecated | xas.dev/pod | billing-abc | api       | 600m       |
      When the controller actuates vertical scaling for "billing"
      Then pod "billing-abc" container "api" should resize to "400m" CPU

    Example: Deprecated pod entry applies when labelled entries are empty
      Given Deployment "billing" has pod "billing-abc" running container "api"
      And the recommendation for "billing" includes:
        | source     | key         | value       | container | cpuRequest |
        | deprecated | xas.dev/pod | billing-abc | api       | 200m       |
        | workload   | (none)      | (none)      | api       | 150m       |
      When the controller actuates vertical scaling for "billing"
      Then pod "billing-abc" container "api" should resize to "200m" CPU

    Example: Unmatched pod uses deprecated entry before workload fallback
      Given Deployment "billing" has pod "billing-xyz" running container "api"
      And the recommendation for "billing" includes:
        | source     | key         | value       | container | cpuRequest |
        | labelled   | xas.dev/pod | billing-abc | api       | 400m       |
        | deprecated | xas.dev/pod | billing-xyz | api       | 200m       |
        | workload   | (none)      | (none)      | api       | 150m       |
      When the controller actuates vertical scaling for "billing"
      Then pod "billing-xyz" container "api" should resize to "200m" CPU

  Rule: Pods match labelled entries by identity or labels and merge maxima
    Each pod matches labelled entries by xas.dev/pod against pod name,
    kubernetes.io/hostname against target node name (spec.nodeName or
    single-node metadata.name nodeAffinity), or any other key against pod
    labels or its target node's labels. Multiple matches merge by taking the
    maximum per resource and container; unmatched pods use workload resources.

    Example: Pod matches recommendation by assigned node hostname
      Given DaemonSet "log-agent" has pod "log-agent-7k2p9" on node "worker-east"
      And the recommendation for "log-agent" includes:
        | source   | key                    | value       | container | cpuRequest |
        | labelled | kubernetes.io/hostname | worker-east | fluentbit | 500m       |
        | workload | (none)                 | (none)      | fluentbit | 150m       |
      When the controller actuates vertical scaling for "log-agent"
      Then pod "log-agent-7k2p9" container "fluentbit" should resize to "500m" CPU

    Example: Pod matches recommendation by pod label
      Given Deployment "checkout" has pod "checkout-8x2q" with label "tier=canary"
      And the recommendation for "checkout" includes:
        | source   | key    | value  | container | cpuRequest |
        | labelled | tier   | canary | web       | 450m       |
        | workload | (none) | (none) | web       | 200m       |
      When the controller actuates vertical scaling for "checkout"
      Then pod "checkout-8x2q" container "web" should resize to "450m" CPU

    Example: Scheduled pod matches recommendation by assigned node label
      Given node "gpu-node-1" has label "accelerator=nvidia-a100"
      And Deployment "infer" has pod "infer-a1b2" scheduled on node "gpu-node-1"
      And the recommendation for "infer" includes:
        | source   | key         | value       | container | cpuRequest |
        | labelled | accelerator | nvidia-a100 | server    | 900m       |
        | workload | (none)      | (none)      | server    | 250m       |
      When the controller actuates vertical scaling for "infer"
      Then pod "infer-a1b2" container "server" should resize to "900m" CPU

    Example: Unscheduled pod ignores node labels and uses workload fallback
      Given node "gpu-node-1" has label "accelerator=nvidia-a100"
      And Deployment "infer" has unscheduled pod "infer-new" without pod labels
      And the recommendation for "infer" includes:
        | source   | key         | value       | container | cpuRequest |
        | labelled | accelerator | nvidia-a100 | server    | 900m       |
        | workload | (none)      | (none)      | server    | 250m       |
      When resources are selected for pod "infer-new"
      Then pod "infer-new" container "server" should receive "250m" CPU

    Example: Multiple matching entries merge by maximum per container and resource
      Given node "gpu-node-1" has label "accelerator=nvidia-a100"
      And Deployment "infer" has pod "infer-a1b2" scheduled on node "gpu-node-1"
      And the recommendation for "infer" includes:
        | source   | key                    | value       | container | cpuRequest | memoryRequest |
        | labelled | kubernetes.io/hostname | gpu-node-1  | server    | 500m       | 256Mi         |
        | labelled | accelerator            | nvidia-a100 | server    | 300m       | 512Mi         |
        | labelled | kubernetes.io/hostname | gpu-node-1  | sidecar   | 100m       | 64Mi          |
      When the controller actuates vertical scaling for "infer"
      Then pod "infer-a1b2" should resize to:
        | container | cpuRequest | memoryRequest |
        | server    | 500m       | 512Mi         |
        | sidecar   | 100m       | 64Mi          |

    Example: Unmatched pod falls back to merged workload resources
      Given Deployment "api" has pod "api-new" running container "app"
      And the recommendation for "api" includes:
        | source   | key         | value   | container | cpuRequest | memoryRequest |
        | labelled | xas.dev/pod | api-old | app       | 700m       | 1Gi           |
        | workload | (none)      | (none)  | app       | 200m       | 512Mi         |
        | workload | (none)      | (none)  | app       | 350m       | 256Mi         |
      When the controller actuates vertical scaling for "api"
      Then pod "api-new" should resize to:
        | container | cpuRequest | memoryRequest |
        | app       | 350m       | 512Mi         |

  Rule: Actuation tries in-place resize first and falls back to eviction
    In-place updates via pods/resize avoid disruption when node capacity allows.
    When inPlaceFallback is EvictOnFailure (default Ignore), unsupported
    resizes and Infeasible or Deferred PodResizePending pods are evicted
    immediately so the mutating admission webhook can size replacement pods
    using the same pod and label matching rules.

    Example: Feasible pod resize updates resources in place without eviction
      Given Burstable pod "api-7f9b" of "api" requests "100m" CPU for "app"
      And the recommendation for "api" includes:
        | source   | key         | value    | container | cpuRequest |
        | labelled | xas.dev/pod | api-7f9b | app       | 300m       |
      When the controller actuates vertical scaling for "api"
      Then pod "api-7f9b" should resize via pods/resize to "300m" CPU for "app"
      And pod "api-7f9b" should not be evicted

    Example: Synchronous resize failure evicts a BestEffort pod under EvictOnFailure
      Given policy "api" uses inPlaceFallback "EvictOnFailure"
      And BestEffort pod "api-4k8m" of "api" has no CPU requests
      And the recommendation for "api" includes:
        | source   | key         | value    | container | cpuRequest |
        | labelled | xas.dev/pod | api-4k8m | app       | 250m       |
      When the controller actuates vertical scaling for "api"
      Then pod "api-4k8m" should be evicted

    Scenario Outline: Pending kubelet resize evicts immediately under EvictOnFailure
      Given policy "api" uses inPlaceFallback "EvictOnFailure"
      And Burstable pod "api-7f9b" of "api" has a pending resize
      And pod "api-7f9b" reports "PodResizePending" with reason "<reason>"
      When the controller actuates vertical scaling for "api"
      Then pod "api-7f9b" should be evicted

      Examples:
        | reason     |
        | Infeasible |
        | Deferred   |

    Example: Default Ignore policy skips eviction when resize fails
      Given policy "api" uses the default inPlaceFallback "Ignore"
      And Burstable pod "api-7f9b" of "api" has a pending resize
      And pod "api-7f9b" reports "PodResizePending" with reason "Infeasible"
      When the controller actuates vertical scaling for "api"
      Then pod "api-7f9b" should not be evicted

    Example: Admission webhook injects per-pod resources onto recreated StatefulSet pod
      Given the recommendation for StatefulSet "cache" includes:
        | source   | key         | value   | container | cpuRequest | memoryRequest |
        | labelled | xas.dev/pod | cache-0 | redis     | 300m       | 512Mi         |
        | labelled | xas.dev/pod | cache-1 | redis     | 800m       | 1Gi           |
        | workload | (none)      | (none)  | redis     | 800m       | 1Gi           |
      When replacement pod "cache-0" for "cache" is submitted for admission
      Then admitted pod "cache-0" should request for "redis":
        | cpuRequest | memoryRequest |
        | 300m       | 512Mi         |

    Example: Admission webhook injects workload fallback onto renamed Deployment pod
      Given the recommendation for Deployment "api" includes:
        | source   | key         | value    | container | cpuRequest | memoryRequest |
        | labelled | xas.dev/pod | api-7f9b | app       | 300m       | 256Mi         |
        | labelled | xas.dev/pod | api-2m4k | app       | 600m       | 512Mi         |
        | workload | (none)      | (none)   | app       | 600m       | 512Mi         |
      When replacement pod "api-9c2d" for "api" is submitted for admission
      Then admitted pod "api-9c2d" should request for "app":
        | cpuRequest | memoryRequest |
        | 600m       | 512Mi         |

    Example: Admission webhook matches DaemonSet nodeAffinity to target node
      Given the recommendation for DaemonSet "log-agent" includes:
        | source   | key                    | value       | container | cpuRequest |
        | labelled | kubernetes.io/hostname | worker-east | fluentbit | 300m       |
        | labelled | kubernetes.io/hostname | worker-west | fluentbit | 600m       |
        | workload | (none)                 | (none)      | fluentbit | 600m       |
      When pod "log-agent-4p8r2" with nodeAffinity for "worker-east" is admitted
      Then admitted pod "log-agent-4p8r2" should request "300m" CPU for "fluentbit"

    Example: Admission webhook uses workload fallback for unscheduled pod
      Given the recommendation for Deployment "infer" includes:
        | source   | key         | value       | container | cpuRequest |
        | labelled | accelerator | nvidia-t4   | server    | 300m       |
        | labelled | accelerator | nvidia-a100 | server    | 900m       |
        | workload | (none)      | (none)      | server    | 900m       |
      When unscheduled pod "infer-7x3k" for "infer" is submitted for admission
      Then admitted pod "infer-7x3k" should request "900m" CPU for "server"
