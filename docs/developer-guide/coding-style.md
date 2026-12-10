# Coding style

## Golang

This repository follows Golang coding guidelines from
[Effective Go]( https://go.dev/doc/effective_go) as well as Google
[Go style](https://google.github.io/styleguide/go/guide) and
[best practices](https://google.github.io/styleguide/go/best-practices).

### Packages

This repository leans towards isolating conceptually distinct logic in
independent packages. This allows a reader to understand the purpose of the
whole package by only looking at a (limited) number of exported symbols, and
tends to make refactoring easier.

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

Test functions names follow the pattern `Test<Subject>` (e.g.`TestScaleUp`) or
`Test<Subject><Case>` (e.g. `TestScaleUpTimeout`). No underscore.

Favor table-driven tests. Use `t.Run` and name subtests using snake_case as
those can be individually run using `go test -v -run TestMyTable/my_test`.

Report errors using calls to standard `t.Errorf`, t.Fatalf`, and other variants
for these functions. The error message follows normal log message convention,
e.g. it normally starts with an uppercase.
