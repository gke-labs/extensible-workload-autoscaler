#!/usr/bin/env bash

set -o errexit
set -o nounset
set -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
KIND="$("${ROOT}/hack/run-tool.sh" --print-bin-path kind)"
CLUSTER_NAME="${CLUSTER_NAME:-xas-e2e}"

echo "Checking for existing kind cluster '$CLUSTER_NAME'..."
if "${KIND}" get clusters | grep -qxF "${CLUSTER_NAME}"; then
  echo "Deleting existing cluster '$CLUSTER_NAME'..."
  "${KIND}" delete cluster --name "${CLUSTER_NAME}"
fi

echo "Creating new kind cluster '$CLUSTER_NAME'..."
"${KIND}" create cluster --name "${CLUSTER_NAME}" --config - <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
featureGates:
  InPlacePodLevelResourcesVerticalScaling: true
  # Required dependency of InPlacePodLevelResourcesVerticalScaling in k8s v1.35.
  NodeDeclaredFeatures: true
EOF

echo "Cluster '$CLUSTER_NAME' is ready!"
kubectl cluster-info --context "kind-${CLUSTER_NAME}"
