# Coding style

## Golang

This repository follows Golang coding guidelines from [Effective Go] as well as
Google [Go style] and [best practices].

### Packages

This repository leans towards isolating conceptually distinct logic in
independent packages. This allows a reader to understand the purpose of the
whole package by only looking at a (limited) number of exported symbols, and
tends to make refactoring easier.

### Conventions

- **Dependencies:** check the repository and its existing dependencies before
  writing custom helpers (for example, use `k8s.io/apimachinery/pkg/util/wait`
  for retry backoff).
- **Package-level declarations:** in production files, group package-level
  `const` and `var` declarations at the top of the file right after imports
  (constants first, then variables). In large test files, placing a `const` or
  `var` right before the subset of tests that uses it is fine.
- **Boolean literal arguments:** annotate boolean literals at call sites with
  the parameter name, e.g. `serveMetrics(t, body, true /* tls */)`.
- **Contexts and errors:** functions taking `context.Context` should return an
  `error` wrapped with `%w` and let the caller log it once at the top level.
  Do not log errors caused by context cancellation during shutdown; check
  `ctx.Err() != nil` rather than `errors.Is(err, context.Canceled)` after gRPC
  calls (cancelled RPCs return a gRPC `Canceled` status).

## Comments

Non-trivial functions should be commented, and trivial functions should not.
Comments help understand the codebase, they don't duplicate it: comment of a
function should explain *what* it does, not *how* it does it. In-line comments
should be used to describe non-trivial code lines.

In general, comments should be brief. Comments relating to APIs (e.g. RPCs or
CRDs) are important and can be more thorough (e.g. they can provide an example).

## Tests

Use standard library testing only: do not use assertion libraries.

Use real implementations when one exists (e.g. `envtest` for Kubernetes API),
otherwise, if possible, a realistic fake, otherwise a hardcoded stub. Do not use
any mocking libraries.

Test function names follow the pattern `Test<Subject>` (e.g. `TestScaleUp`) or
`Test<Subject><Case>` (e.g. `TestScaleUpTimeout`). No underscore.

Favor table-driven tests. Use `t.Run` and name subtests using snake_case as
those can be individually run using `go test -v -run TestMyTable/my_test`.

Report errors using calls to standard `t.Errorf`, `t.Fatalf`, and other variants
for these functions. The error message follows normal log message convention,
e.g. it normally starts with an uppercase.

- **No assert-style helpers:** keep checks and `t.Errorf`/`t.Fatalf` assertions
  in the test function itself. Test setup helpers (e.g. creating test fixtures
  or starting a fake server) may call `t.Helper()` and `t.Fatalf` on setup
  errors.
- **Contexts:** use `t.Context()` instead of `context.Background()`, except in
  `t.Cleanup` callbacks where `t.Context()` is already cancelled.
- **Concurrency and timers:** avoid real sleeps or polling; test goroutines and
  timers deterministically in a `testing/synctest` bubble (`synctest.Test`).


<!-- References -->

[Effective Go]: https://go.dev/doc/effective_go
[Go style]: https://google.github.io/styleguide/go/guide
[best practices]: https://google.github.io/styleguide/go/best-practices
