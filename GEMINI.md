# xAS (Extensible Workload Autoscaler) repository

This is the repository for xAS, a decoupled, model-based autoscaling system for Kubernetes. It separates metric collection, decision making, and actuation into distinct microservices, allowing for greater flexibility and extensibility compared to the standard Horizontal Pod Autoscaler (HPA) and Vertical Pod Autoscaler (VPA).

## Rules to follow when updating the repository

Follow the guidelines under `docs/developer-guide` and `docs/design`.

In particular, abide to the
[coding style guide](docs/developer-guide/coding-style.md), and ensure updates
match the [directory structure](docs/developer-guide/directory-structure.md).
Ignore the ['contributing' guide](docs/developer-guide/contributing.md).

### Testing and debugging

Before considering a non-trivial code update done, run tests. Only run unit
tests (`make test`) for simpler changes that only touch a limited, related set
of Go files, and a more complete test suite (`make verify`) for complex updates
(e.g. non-trivially touching API files).

If needed, hit the xAS Server `/storez` endpoint to dump the xAS Server state.

### Alignement with design

The `docs/design` folder contains design documents. Ensure any code update
follows the related designs. Each file is related to a particular subject: only
consider the files related to the code being updated.

