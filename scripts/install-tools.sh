#!/usr/bin/env bash
# Инструменты для локального MGMT-кластера: kind, clusterctl, kubectl.
# Ставятся в ~/.local/bin (или в каталог из PIER_TOOLS_BIN) без прав администратора.
# Работает в Linux и WSL. Нужны Docker и curl.
set -euo pipefail

KIND_VERSION="${KIND_VERSION:-v0.33.0}"
CAPI_VERSION="${CAPI_VERSION:-v1.14.4}"
KUBECTL_VERSION="${KUBECTL_VERSION:-v1.35.8}"
BIN="${PIER_TOOLS_BIN:-$HOME/.local/bin}"

case "$(uname -m)" in
  x86_64) ARCH=amd64 ;;
  aarch64 | arm64) ARCH=arm64 ;;
  *) echo "неизвестная архитектура: $(uname -m)" >&2; exit 1 ;;
esac

mkdir -p "$BIN"

fetch() { # имя, адрес
  echo "$1 <- $2"
  curl -fsSL --retry 3 -o "$BIN/$1.tmp" "$2"
  chmod +x "$BIN/$1.tmp"
  mv "$BIN/$1.tmp" "$BIN/$1"
}

have() { # имя, строка версии в выводе
  [ -x "$BIN/$1" ] && "$BIN/$1" ${3:-version} 2>/dev/null | grep -q "$2"
}

have kind "${KIND_VERSION#v}" ||
  fetch kind "https://github.com/kubernetes-sigs/kind/releases/download/${KIND_VERSION}/kind-linux-${ARCH}"
have clusterctl "$CAPI_VERSION" ||
  fetch clusterctl "https://github.com/kubernetes-sigs/cluster-api/releases/download/${CAPI_VERSION}/clusterctl-linux-${ARCH}"
have kubectl "$KUBECTL_VERSION" "version --client" ||
  fetch kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${ARCH}/kubectl"

echo
"$BIN/kind" version
"$BIN/clusterctl" version -o short
"$BIN/kubectl" version --client | head -1
case ":$PATH:" in
  *":$BIN:"*) ;;
  *) echo; echo "Добавьте в PATH: export PATH=\"$BIN:\$PATH\"" ;;
esac
