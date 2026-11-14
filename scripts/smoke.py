"""Проверка запущенного сервиса сквозным сценарием.

Создаёт шаблон и квоту, заказывает кластер, ждёт готовности, получает kubeconfig,
усыпляет, будит и удаляет кластер. Нужны работающие сервер API, исполнитель и
адаптер fake.

    uv run poe smoke
    uv run poe smoke --url http://localhost:8000 --token "$(uv run poe -q dev-token)"
    uv run poe smoke --provider docker     настоящий кластер, нужен MGMT-кластер
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
import uuid
from typing import Any

import httpx

STABLE = {"ready", "sleeping", "error", "failed", "deleted"}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--token", default=None, help="по умолчанию создаётся dev_token.py")
    parser.add_argument("--tenant", default="team-a")
    parser.add_argument("--provider", default="fake", help="fake или docker")
    parser.add_argument("--k8s-version", default=None)
    parser.add_argument("--timeout", type=float, default=None, help="секунд на один переход")
    args = parser.parse_args()

    real = args.provider != "fake"
    version = args.k8s_version or ("1.35.8" if real else "1.31")
    zone = "local" if real else "zone-a"
    # Настоящему кластеру нужны минуты, адаптеру без внешних систем секунды.
    timeout = args.timeout or (900 if real else 120)

    token = (
        args.token
        or subprocess.run(
            [sys.executable, "scripts/dev_token.py"], capture_output=True, text=True, check=True
        ).stdout.strip()
    )
    client = httpx.Client(
        base_url=args.url, headers={"Authorization": f"Bearer {token}"}, timeout=10
    )
    tenant = f"/api/v1/tenants/{args.tenant}"

    def call(method: str, path: str, expected: int, **kwargs: Any) -> httpx.Response:
        response = client.request(method, path, **kwargs)
        if response.status_code != expected:
            raise SystemExit(f"{method} {path}: {response.status_code} {response.text}")
        print(f"  {method} {path} -> {response.status_code}")
        return response

    def wait(cluster_id: str, phase: str) -> None:
        deadline = time.monotonic() + timeout
        current = ""
        while time.monotonic() < deadline:
            current = client.get(f"{tenant}/clusters/{cluster_id}").json()["phase"]
            if current == phase:
                print(f"  фаза: {phase}")
                return
            if current in STABLE - {phase} and current in {"error", "failed"}:
                break
            time.sleep(1)
        raise SystemExit(f"кластер не дошёл до фазы {phase}, текущая фаза {current}")

    suffix = uuid.uuid4().hex[:6]
    print("Готовность сервиса")
    call("GET", "/readyz", 200)
    print("Кто я:", call("GET", "/api/v1/me", 200).json())

    print("Шаблон и квота")
    template = call(
        "POST",
        "/api/v1/templates",
        201,
        json={
            "name": f"smoke-{suffix}",
            "provider": args.provider,
            "k8s_version": version,
            "defaults": {
                "control_plane": {"count": 1, "flavor": "2vcpu-4gb", "disk_gb": 50},
                "node_pools": [
                    {"name": "default", "flavor": "2vcpu-4gb", "disk_gb": 50, "count": 2}
                ],
                "zone": zone,
            },
        },
    ).json()
    call(
        "PUT",
        f"{tenant}/quota",
        200,
        json={
            "limit": {
                "vcpu": 64,
                "ram_gb": 128,
                "disk_gb": 2000,
                "load_balancers": 8,
                "public_ips": 8,
                "clusters": 8,
            }
        },
    )

    print("Создание")
    cluster = call(
        "POST",
        f"{tenant}/clusters",
        202,
        json={"name": f"smoke-{suffix}", "template_id": template["id"], "ttl": "PT1H"},
    ).json()
    cluster_id = cluster["id"]
    wait(cluster_id, "ready")

    print("Доступ: kubeconfig выдаётся один раз")
    call("POST", f"{tenant}/clusters/{cluster_id}/kubeconfig", 200)
    call("POST", f"{tenant}/clusters/{cluster_id}/kubeconfig", 409)

    print("Масштабирование")
    call(
        "PATCH",
        f"{tenant}/clusters/{cluster_id}",
        202,
        json={"node_pools": [{"name": "default", "count": 3}]},
    )
    wait(cluster_id, "ready")

    print("Сон и пробуждение")
    call("POST", f"{tenant}/clusters/{cluster_id}/sleep", 202)
    wait(cluster_id, "sleeping")
    call("POST", f"{tenant}/clusters/{cluster_id}/wake", 202)
    wait(cluster_id, "ready")

    print("Удаление")
    call("DELETE", f"{tenant}/clusters/{cluster_id}", 202)
    wait(cluster_id, "deleted")
    call("DELETE", f"/api/v1/templates/{template['id']}", 204)

    history = call("GET", f"{tenant}/clusters/{cluster_id}/events", 200).json()["items"]
    print("История:", " -> ".join(event["type"] for event in history))
    quota = call("GET", f"{tenant}/quota", 200).json()
    print("Занято после удаления:", quota["committed"])
    print("Сценарий пройден")


if __name__ == "__main__":
    main()
