#!/usr/bin/env bash
# Локальный MGMT-кластер для разработки и тестов адаптера Docker:
# kind + Cluster API + провайдер CAPD. Повторный запуск безопасен.
#
#   deploy/mgmt/up.sh        поднять
#   deploy/mgmt/up.sh down   удалить вместе с WL-кластерами
#
# kubeconfig записывается в .dev/mgmt.kubeconfig (PIER_CAPI__KUBECONFIG).
set -euo pipefail

export PATH="${PIER_TOOLS_BIN:-$HOME/.local/bin}:$PATH"
cd "$(dirname "$0")/../.."

NAME="${PIER_MGMT_NAME:-pier-mgmt}"
CAPI_VERSION="${CAPI_VERSION:-v1.14.4}"
MGMT_IMAGE="${PIER_MGMT_IMAGE:-kindest/node:v1.35.8}"
KUBECONFIG_FILE="${PIER_MGMT_KUBECONFIG:-$PWD/.dev/mgmt.kubeconfig}"

if [ "${1:-up}" = down ]; then
  # Сначала узлы WL-кластеров: это контейнеры CAPD вне кластера kind.
  leftovers=$(docker ps -a --format '{{.Names}}' | grep -E '^c-[0-9a-f]{32}-' || true)
  [ -z "$leftovers" ] || echo "$leftovers" | xargs -r docker rm -f -v >/dev/null
  kind delete cluster --name "$NAME"
  rm -f "$KUBECONFIG_FILE"
  exit 0
fi

# Узлы в контейнерах упираются в пределы inotify: рабочие узлы не присоединяются,
# в журнале containerd «too many open files».
instances=$(sysctl -n fs.inotify.max_user_instances 2>/dev/null || echo 0)
if [ "$instances" -lt 512 ]; then
  echo "fs.inotify.max_user_instances=$instances, этого мало для узлов в контейнерах." >&2
  echo "Выполните под root (в WSL: wsl -u root):" >&2
  echo "  printf 'fs.inotify.max_user_watches = 1048576\nfs.inotify.max_user_instances = 8192\n' > /etc/sysctl.d/99-kind-inotify.conf && sysctl --system" >&2
  exit 1
fi

mkdir -p "$(dirname "$KUBECONFIG_FILE")"
if ! kind get clusters 2>/dev/null | grep -qx "$NAME"; then
  kind create cluster --name "$NAME" --image "$MGMT_IMAGE" --config deploy/mgmt/kind.yaml \
    --kubeconfig "$KUBECONFIG_FILE" --wait 120s
else
  kind export kubeconfig --name "$NAME" --kubeconfig "$KUBECONFIG_FILE" >/dev/null
fi
export KUBECONFIG="$KUBECONFIG_FILE"

if ! kubectl get namespace capd-system >/dev/null 2>&1; then
  clusterctl init \
    --core "cluster-api:${CAPI_VERSION}" \
    --bootstrap "kubeadm:${CAPI_VERSION}" \
    --control-plane "kubeadm:${CAPI_VERSION}" \
    --infrastructure "docker:${CAPI_VERSION}" \
    --wait-providers
fi

kubectl wait --for=condition=Available --timeout=300s deployment --all \
  -n capi-system -n capd-system \
  -n capi-kubeadm-bootstrap-system -n capi-kubeadm-control-plane-system >/dev/null 2>&1 ||
  for ns in capi-system capd-system capi-kubeadm-bootstrap-system capi-kubeadm-control-plane-system; do
    kubectl wait --for=condition=Available --timeout=300s deployment --all -n "$ns"
  done

echo
echo "MGMT-кластер готов: $KUBECONFIG_FILE"
kubectl get providers -A --no-headers 2>/dev/null | awk '{print "  " $2 " " $5}' || true
