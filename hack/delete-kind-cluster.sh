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
  echo "Cluster '$CLUSTER_NAME' deleted."
else
  echo "Cluster '$CLUSTER_NAME' not found."
fi
