#!/usr/bin/env bash

# Copyright AppsCode Inc. and Contributors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# (Re)deploys the petset controller and its admission webhooks on the hub cluster, from
# the image petset-dcdr:test (rebuild it with REBUILD=1). Real webhooks, self-signed cert.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
IMG=petset-dcdr:test
if [[ ${REBUILD:-} == 1 ]]; then
    (cd "$DCDR_ROOT" && CGO_ENABLED=0 go build -mod=vendor -o "$DCDR_STATE/petset" ./cmd/petset)
    docker build -q -t $IMG -f "$DCDR_STATE/Dockerfile" "$DCDR_STATE" >/dev/null
    kind load docker-image $IMG --name $HUB
fi
T=$DCDR_STATE/webhook-cert
mkdir -p "$T"
if [[ ! -f $T/tls.crt ]]; then
    openssl req -x509 -newkey rsa:2048 -nodes -days 30 -keyout "$T/tls.key" -out "$T/tls.crt" \
        -subj "/CN=petset.petset-system.svc" \
        -addext "subjectAltName=DNS:petset.petset-system.svc,DNS:petset.petset-system.svc.cluster.local" 2>/dev/null
fi
CA=$(base64 -w0 <"$T/tls.crt")
hubk create ns petset-system --dry-run=client -o yaml | hubk apply -f - >/dev/null
hubk -n petset-system create secret tls petset-cert --cert="$T/tls.crt" --key="$T/tls.key" --dry-run=client -o yaml | hubk apply -f - >/dev/null
cat <<EOT | hubk apply -f - >/dev/null
apiVersion: v1
kind: ServiceAccount
metadata: {name: petset, namespace: petset-system}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: petset-test-admin}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: cluster-admin}
subjects: [{kind: ServiceAccount, name: petset, namespace: petset-system}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: petset, namespace: petset-system}
spec:
  replicas: 1
  selector: {matchLabels: {app: petset}}
  template:
    metadata: {labels: {app: petset}}
    spec:
      serviceAccountName: petset
      containers:
      - name: petset
        image: $IMG
        imagePullPolicy: Never
        args: [run, --cert-dir=/certs, --metrics-secure=false, --v=2]
        volumeMounts: [{name: cert, mountPath: /certs}]
        ports: [{containerPort: 9443}]
      volumes: [{name: cert, secret: {secretName: petset-cert}}]
---
apiVersion: v1
kind: Service
metadata: {name: petset, namespace: petset-system}
spec:
  selector: {app: petset}
  ports: [{port: 443, targetPort: 9443}]
---
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingWebhookConfiguration
metadata: {name: petset}
webhooks:
- name: mpetset.kb.io
  admissionReviewVersions: [v1]
  sideEffects: None
  failurePolicy: Fail
  clientConfig: {service: {name: petset, namespace: petset-system, path: /mutate-apps-k8s-appscode-com-v1-petset}, caBundle: $CA}
  rules: [{apiGroups: [apps.k8s.appscode.com], apiVersions: [v1], operations: [CREATE, UPDATE], resources: [petsets]}]
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingWebhookConfiguration
metadata: {name: petset}
webhooks:
- name: vpetset.kb.io
  admissionReviewVersions: [v1]
  sideEffects: None
  failurePolicy: Fail
  clientConfig: {service: {name: petset, namespace: petset-system, path: /validate-apps-k8s-appscode-com-v1-petset}, caBundle: $CA}
  rules: [{apiGroups: [apps.k8s.appscode.com], apiVersions: [v1], operations: [CREATE, UPDATE], resources: [petsets]}]
EOT
hubk -n petset-system rollout restart deploy/petset >/dev/null
hubk -n petset-system rollout status deploy/petset --timeout=120s
