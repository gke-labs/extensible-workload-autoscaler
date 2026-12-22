# Recommenders best practices

## Parameters

Recommender parameters are defined in a `params` field which contains a
string-to-string map associating parameter names with their values.

### Parameter names

Parameter names are camelCase (e.g. `minCpu`). For parameters related to
owned metrics, see [Owned metrics](#owned-metrics).

### Parameter values

When applicable, the parameter value format should be the standard string
representation of a standard Kubernetes or Golang type. For example, use
`resource.Quantity` or `time.Duration`.

Where it makes sense, allow floats to also be represented as a percentage, e.g.
`0.2` or `20%`.

Use the [recommender parameters library] to ensure consistent behavior and error
messages.

### Parsing library

The [recommender parameters library] contains utilities to parse the `params`
map.

```go
// MyParams specifies the parameters of my recommender.
type MyParams struct {
	Timeout time.Duration      `param:"timeout,max=60s"`
	MinCPU  *resource.Quantity `param:"minCpu,optional"`
	Margin  float64            `param:"margin,allowpercent"`
}

// ...

package params

// Parse fills a pointer to a struct containing typed parameters given a
// user-provided string-to-string map.
func Parse(params any, paramsMap map[string]string) error { /* ... */ }
```

## Owned metrics

xAS strives to make recommenders easy to use. For the most common use cases,
recommenders should define _owned metrics_ instead of requiring users to set
them up themselves.

Recommenders should allow users to replace an _owned metric_ with one they
defined themselves. To do that, they should define an optional `metric`
parameter. If multiple such metrics are defined, add a prefix to the parameter
name, e.g. `cpuMetric`.


<!-- References -->

[recommender parameters library]: /internal/recommender/params/
