Feature: Per-pod vertical scaling
  Workloads with uneven load across pods (such as StatefulSets, DaemonSets, and
  Deployments) need each pod sized independently rather than forcing every pod
  to share a single resource template.

  Recommenders emit label-keyed per-pod resource recommendations alongside a
  workload-wide fallback equal to the maximum per resource across pods. The
  server exposes and arbitrates active labelled entries, while the controller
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
