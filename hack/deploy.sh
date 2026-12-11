#!/usr/bin/env bash
set -o errexit
set -o nounset
set -o pipefail

# Builds and deploys xAS components to a Kubernetes cluster using ko.
#
# By default (when KO_DOCKER_REPO is unset or "kind.local"), builds and loads
# images into a local KinD cluster along with the sample app.
#
# To deploy to an existing non-Kind cluster (e.g. GKE), set KO_DOCKER_REPO to a
# remote container registry:
#   KO_DOCKER_REPO=us-central1-docker.pkg.dev/MY_PROJECT/xas ./hack/deploy.sh
#
# Environment variables:
#   KO_DOCKER_REPO  Destination OCI registry (default: "kind.local").
#   KUBE_CONTEXT    kubectl context to target (default: "kind-${CLUSTER_NAME}" for KinD,
#                   or the current kubectl context for non-Kind clusters).
#   CLUSTER_NAME    KinD cluster name when using KinD (default: "xas-e2e").
#   KO_PLATFORM     Target image platform(s) for remote registries (default: "linux/amd64,linux/arm64").

ROOT="$(git rev-parse --show-toplevel)"
export KO_DOCKER_REPO="${KO_DOCKER_REPO:-kind.local}"

KUBECTL_ARGS=()
KO_ARGS=(resolve)

if [ "${KO_DOCKER_REPO}" = "kind.local" ]; then
  CLUSTER_NAME="${CLUSTER_NAME:-xas-e2e}"
  KUBE_CONTEXT="${KUBE_CONTEXT:-kind-${CLUSTER_NAME}}"
  KUBECTL_ARGS+=(--context="${KUBE_CONTEXT}")
  SAMPLES_IMAGE_NAME="xas-sample:latest"

  # For ko resolve to push images to the KinD image cache.
  # See https://ko.build/configuration/#local-publishing-options
  export KIND_CLUSTER_NAME="${CLUSTER_NAME}"

  echo "=========================================================="
  echo "Building and loading Sample App Docker image into KinD"
  echo "=========================================================="
  make -C "${ROOT}/samples/sample-app/" docker-build IMAGE_TAG="latest"

  echo "Loading Sample App into Kind cluster '${CLUSTER_NAME}'..."
  kind load docker-image "${SAMPLES_IMAGE_NAME}" --name "${CLUSTER_NAME}"

  TARGET_DESC="kind cluster '${CLUSTER_NAME}'"
else
  KO_PLATFORM="${KO_PLATFORM:-linux/amd64,linux/arm64}"
  KO_ARGS+=(--platform="${KO_PLATFORM}")
  if [ -n "${KUBE_CONTEXT:-}" ]; then
    KUBECTL_ARGS+=(--context="${KUBE_CONTEXT}")
    TARGET_DESC="context '${KUBE_CONTEXT}'"
  else
    TARGET_DESC="current kubectl context"
  fi
fi

echo "=========================================================="
echo "Deploying xAS manifests to ${TARGET_DESC} using ko (${KO_DOCKER_REPO})"
echo "=========================================================="

kubectl "${KUBECTL_ARGS[@]}" apply -f "${ROOT}"/manifests/crd/
kubectl "${KUBECTL_ARGS[@]}" wait --for=condition=Established --timeout=60s \
  crd/scalingpolicies.xas.io \
  crd/metricproviderclasses.xas.io \
  crd/recommenderclasses.xas.io

# Build system binaries and resolve manifest references using ko in one unified step.
# A single yaml file must not contain more than 4 ko:// images. Otherwise it will hang.
"${ROOT}"/hack/run-tool.sh ko "${KO_ARGS[@]}" -f "${ROOT}"/manifests/xas-server.yaml | kubectl "${KUBECTL_ARGS[@]}" apply -f -
"${ROOT}"/hack/run-tool.sh ko "${KO_ARGS[@]}" -f "${ROOT}"/manifests/xas-core-node-metrics-provider.yaml | kubectl "${KUBECTL_ARGS[@]}" apply -f -
"${ROOT}"/hack/run-tool.sh ko "${KO_ARGS[@]}" -f "${ROOT}"/manifests/xas-core-recommenders.yaml | kubectl "${KUBECTL_ARGS[@]}" apply -f -
"${ROOT}"/hack/run-tool.sh ko "${KO_ARGS[@]}" -f "${ROOT}"/manifests/xas-core-cluster-metrics-provider.yaml | kubectl "${KUBECTL_ARGS[@]}" apply -f -

echo "=========================================================="
echo "Restarting xAS workloads..."
echo "=========================================================="

# Force restart workloads to pick up the newly built images
kubectl "${KUBECTL_ARGS[@]}" rollout restart deployment -n xas-system xas-server xas-controller xas-core-recommenders xas-core-cluster-metrics-provider || true
kubectl "${KUBECTL_ARGS[@]}" rollout restart daemonset -n xas-system xas-core-node-metrics-provider || true

echo "=========================================================="
echo "Deployment Complete!"
echo "=========================================================="
echo ""
echo "Verify components are running:"
echo "  kubectl get pods -n xas-system"
echo ""
echo "To deploy the 'kubelet-cpu' sample: kubectl apply -f samples/manifests/kubelet-cpu.yaml"
