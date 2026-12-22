# Logging

## Structured logging

xAS uses slog configured to emit [structured logging]. In practice, that means
that log statements can (and should) contain attributes that are provided as
key-value pairs:

```
{"time":"2023-08-04T16:58:02","severity":"INFO","message":"hi","user":"joe"}
```

The `time`, `severity`, and `message` attributes are always provided, while
`user` is a custom attribute.

> [!NOTE]
> The [internal/log/ folder] contains a small library complementing slog. xAS
> components rely on this library to ensure a uniform behavior, and to provide
> utilities such as throttling.

## Logging levels

The table below summarizes the semantics of each logging level. xAS components
must use these consistently.

| Level | Description |
| :--- | :--- |
| Error | The system is certainly misbehaving. The problem may be either a control-plane issue (e.g. a connection to Kubernetes API server is refused), or a data-plane issue (e.g. a user Pod container port is not opened when it should be). |
| Warning | A potential problem that the user should be aware of. The system may not be misbehaving, either because the problem is rare but expected, or because it could retry and recover. |
| Info | An informational message about the system. This is the default logging level: most users should find those useful. If unsure, favor fewer logs: this ensures that useful ones are visible. Do not emit such logs during operations that repeat frequently. |
| Debug | A statement useful for debugging a potential problem, or getting insight on the system performance. Those are typically not seen by users as they do not appear by default. |

## Contextual logging

When all log statements in a code path should contain a given attribute, use
contextual logging to ensure a consistent presence of relevant attributes.

The example below will generate a log with both `metric` and `duration`
attributes:

```go
ctx = log.CtxWithAttrs(ctx, slog.String("metric", metricName))
slog.DebugContext(ctx, "Scraping done", "duration", duration)
```

The attributes expected in the context are: `cluster`, `policy`, `metric` and
`metricOwner` (for path handling a given metric, e.g. metric scraping).

Do not use `<Level>Context` functions if the context is not expected to hold
attributes.

## Attribute keys and values

Use consistent, short attribute names. Use libraries and constants to enforce
consistency. See [`attr.go`] for common attributes.

Attribute values are typically strings, but other types such as `time.Duration`
are serialized properly.

Sometimes a structured value representation is warranted. For instance,
attributes that refer to a Kubernetes object (such as a ScalingPolicy or a Pod)
should be represented by a `log.ObjectRef`. They will be serialized using a
`name` and `namespace` couple:

```go
slog.Warn("Missing pod", log.PodAttr(log.KObj(pod)))

// Outputs:
// "message": "Missing pod", "pod": {"name": "my-pod", "namespace": "my-ns"}
```

## Attribute values

Attributes that refer to a Kubernetes object (such as a ScalingPolicy) should
be represented by a `log.ObjectRef`. They will be represented by a `name` and
`namespace` couple:

```
policy: {
  name: "my-policy",
  namespace: "default"
}
```

## Rate limiting and throttling

Identical messages should not be repeated. Use a log throttler to ensure that a
given call site doesn't emit logs more often than about every 10 minutes.

The examples below emit log statements at most every minute:

```go
log.OnceEvery(time.Minute).WarnContext(ctx, "Read error")

// At most every minute per metric: logs for different metrics may appear in the
// same minute.
log.OnceEvery(time.Minute, throttle.MatchAttrs("metric")).
  Warn("Read error", "metric", "http_duration")

// Same as above, but the 'metric' attribute is found in the context.
log.OnceEvery(time.Minute, throttle.MatchAttrs("metric")).
  WarnContext(ctx, "Read error")
```

The last example should be used as an inspiration for all logs that may repeat
but be related to different entities. For example, a perioding metric scrapping
error message should be throttled, but only if it relates to the same metric.


<!-- References -->

[internal/log/ folder]: /internal/log/
[structured logging]: https://go.dev/blog/slog
[`attr.go`]: /internal/log/attr.go
