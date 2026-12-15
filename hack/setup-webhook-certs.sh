#!/usr/bin/env bash
set -o errexit
set -o nounset
set -o pipefail

# Generates a self-signed TLS certificate for the xas-controller mutating
# admission webhook, stores it in Secret xas-system/xas-controller-webhook-tls,
# and applies the MutatingWebhookConfiguration with the matching CA bundle.

CLUSTER_NAME="${CLUSTER_NAME:-xas-e2e}"
KUBE_CONTEXT="${KUBE_CONTEXT:-kind-${CLUSTER_NAME}}"
NAMESPACE="xas-system"
SERVICE="xas-controller-webhook"
SECRET_NAME="xas-controller-webhook-tls"
WEBHOOK_NAME="xas-controller-pod-mutator"

TMPDIR="$(mktemp -d)"
trap 'rm -rf "${TMPDIR}"' EXIT

cat > "${TMPDIR}/csr.conf" <<EOF
[req]
req_extensions = v3_req
distinguished_name = req_distinguished_name
prompt = no

[req_distinguished_name]
CN = ${SERVICE}.${NAMESPACE}.svc

[v3_req]
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = @alt_names

[alt_names]
DNS.1 = ${SERVICE}.${NAMESPACE}.svc
DNS.2 = ${SERVICE}.${NAMESPACE}.svc.cluster.local
EOF

openssl genrsa -out "${TMPDIR}/ca.key" 2048 >/dev/null
openssl req -x509 -new -nodes -key "${TMPDIR}/ca.key" -sha256 -days 365 \
  -subj "/CN=${WEBHOOK_NAME}-ca" \
  -out "${TMPDIR}/ca.crt" >/dev/null

openssl genrsa -out "${TMPDIR}/tls.key" 2048 >/dev/null
openssl req -new -key "${TMPDIR}/tls.key" \
  -config "${TMPDIR}/csr.conf" \
  -out "${TMPDIR}/tls.csr" >/dev/null
openssl x509 -req -in "${TMPDIR}/tls.csr" \
  -CA "${TMPDIR}/ca.crt" -CAkey "${TMPDIR}/ca.key" -CAcreateserial \
  -days 365 -sha256 \
  -extensions v3_req -extfile "${TMPDIR}/csr.conf" \
  -out "${TMPDIR}/tls.crt" >/dev/null

CA_BUNDLE="$(base64 < "${TMPDIR}/ca.crt" | tr -d '\n')"

kubectl --context="${KUBE_CONTEXT}" create namespace "${NAMESPACE}" \
  --dry-run=client -o yaml | kubectl --context="${KUBE_CONTEXT}" apply -f -

kubectl --context="${KUBE_CONTEXT}" create secret tls "${SECRET_NAME}" \
  --namespace="${NAMESPACE}" \
  --cert="${TMPDIR}/tls.crt" \
  --key="${TMPDIR}/tls.key" \
  --dry-run=client -o yaml | kubectl --context="${KUBE_CONTEXT}" apply -f -

cat <<EOF | kubectl --context="${KUBE_CONTEXT}" apply -f -
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingWebhookConfiguration
metadata:
  name: ${WEBHOOK_NAME}
webhooks:
  - name: pods.xas.io
    admissionReviewVersions: ["v1"]
    sideEffects: None
    failurePolicy: Ignore
    timeoutSeconds: 5
    namespaceSelector:
      matchExpressions:
        - key: kubernetes.io/metadata.name
          operator: NotIn
          values: ["xas-system", "kube-system"]
    clientConfig:
      service:
        name: ${SERVICE}
        namespace: ${NAMESPACE}
        path: /
        port: 443
      caBundle: ${CA_BUNDLE}
    rules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["CREATE"]
        resources: ["pods"]
        scope: Namespaced
EOF
