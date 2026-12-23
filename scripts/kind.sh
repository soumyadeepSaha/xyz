#!/usr/bin/env bash
# Runs the whole project on a real Kubernetes cluster on this machine and checks it: every service as its own pods, the
# judges' 23 checks, then a pod killed in the middle of a sale. Needs Docker, Go, kind, kubectl, helm and k6.
#   scripts/kind.sh          the site stays up on http://localhost:18080 afterwards
#   kind delete cluster --name dhamaka
set -euo pipefail
cd "$(dirname "$0")/.."
name=dhamaka site=http://localhost:18080
kubectl() { command kubectl --context "kind-$name" "$@"; }

echo "== a cluster, and the image inside it"
grep -qx "$name" <<<"$(kind get clusters 2>/dev/null)" || kind create cluster --name "$name" --wait 2m --config - <<END
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraPortMappings: [{ containerPort: 30080, hostPort: 18080, listenAddress: 127.0.0.1 }]
END
docker build -q -t blinkut:latest .
kind load docker-image blinkut:latest --name "$name"

echo "== CPU numbers for the autoscaler"
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.2/components.yaml >/dev/null
kubectl -n kube-system patch deployment metrics-server --type json \
  -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' >/dev/null

echo "== the project"
helm upgrade --install blinkut deploy/helm/blinkut -f deploy/helm/kind-values.yaml --kube-context "kind-$name" --wait --timeout 6m
kubectl get pods -o wide
for _ in $(seq 60); do curl -fsS -m 3 "$site/ready" && break; sleep 2; done

echo "== the judges' steps"
go run ./cmd/blinkut verify "$site"

echo "== the autoscaler can see the load"
kubectl wait --for=condition=ScalingActive hpa --all --timeout=3m
kubectl get hpa

echo "== a sale, with one inventory pod killed in the middle"
k6 run -q --no-usage-report -e BASE_URL="$site" -e DURATION=30 -e STOCK=1000 loadtest/flash-sale.js & sale=$!
sleep 20
pod="$(kubectl get pods -l app.kubernetes.io/name=inventory -o name | head -1)"
kubectl delete "$pod" --grace-period=0 --force
wait "$sale"
kubectl rollout status deployment/blinkut-inventory --timeout=2m
kubectl get pods
echo "KUBERNETES: ALL GOOD"
