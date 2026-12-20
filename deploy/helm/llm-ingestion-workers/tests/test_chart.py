"""The rendered chart keeps the two roles apart (Ingestion Workers LLD 13.3, 13.5, 16.1, IWS-12).

Run by `make chart-check`, which has `helm` and PyYAML; it renders the real chart with `helm template`.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parent.parent
ROLES = ("ingest", "erase")


def render(*args: str) -> list[dict]:
    out = subprocess.run(
        ["helm", "template", "x", str(CHART), *args], check=True, capture_output=True, text=True
    ).stdout
    return [d for d in yaml.safe_load_all(out) if d]


def of_kind(docs: list[dict], kind: str) -> list[dict]:
    return [d for d in docs if d["kind"] == kind]


@pytest.fixture(scope="module")
def full() -> list[dict]:
    """Every optional object on, the way `make chart-check` lints it."""
    return render("-f", str(CHART / "ci-values.yaml"))


@pytest.fixture(scope="module")
def deployments(full: list[dict]) -> dict[str, dict]:
    return {d["metadata"]["labels"]["llm.bcbp/role"]: d for d in of_kind(full, "Deployment")}


def pod(dep: dict) -> dict:
    return dep["spec"]["template"]["spec"]


def secret_names(dep: dict) -> set[str]:
    p = pod(dep)
    names = {v["secret"]["secretName"] for v in p["volumes"] if "secret" in v}
    names |= {e["secretRef"]["name"] for c in p["containers"] for e in c.get("envFrom", [])}
    return names


def test_one_deployment_per_work_queue(deployments: dict[str, dict]) -> None:
    assert set(deployments) == set(ROLES)
    for role, dep in deployments.items():
        assert dep["metadata"]["name"] == f"llm-ingestion-workers-{role}"
        env = {e["name"]: e["value"] for e in pod(dep)["containers"][0]["env"]}
        assert env["WORKER_ROLE"] == role


def test_each_role_has_its_own_service_account(
    full: list[dict], deployments: dict[str, dict]
) -> None:
    accounts = {d["metadata"]["name"] for d in of_kind(full, "ServiceAccount")}
    assert accounts == {"llm-ingestion-workers-ingest", "llm-ingestion-workers-erase"}
    for role, dep in deployments.items():
        assert pod(dep)["serviceAccountName"] == f"llm-ingestion-workers-{role}"


def test_no_role_mounts_the_others_secret(deployments: dict[str, dict]) -> None:
    mine = {role: secret_names(dep) for role, dep in deployments.items()}
    assert mine["ingest"].isdisjoint(mine["erase"])
    for role, names in mine.items():
        assert names, f"{role} mounts no secret"
        assert all(n.startswith(f"llm-ingestion-workers-{role}-") for n in names), names
        # secret, certificate and codec key: three distinct secrets per role
        assert len(names) == 3


def test_floor_controls(deployments: dict[str, dict]) -> None:
    for dep in deployments.values():
        p = pod(dep)
        c = p["containers"][0]
        assert p["securityContext"]["runAsNonRoot"] is True
        assert p["securityContext"]["runAsUser"] == 10001
        assert p["securityContext"]["seccompProfile"] == {"type": "RuntimeDefault"}
        assert c["securityContext"]["readOnlyRootFilesystem"] is True
        assert c["securityContext"]["allowPrivilegeEscalation"] is False
        assert c["securityContext"]["capabilities"] == {"drop": ["ALL"]}
        assert p["automountServiceAccountToken"] is False


def test_no_tmp_and_no_host_paths(deployments: dict[str, dict]) -> None:
    for dep in deployments.values():
        p = pod(dep)
        mounts = {m["mountPath"] for m in p["containers"][0]["volumeMounts"]}
        assert not any(m == "/tmp" or m.startswith("/tmp/") for m in mounts)
        assert "hostPath" not in {k for v in p["volumes"] for k in v}
        env = {e["name"]: e["value"] for e in p["containers"][0]["env"]}
        assert env["TMPDIR"] == "/scratch"
        assert "/scratch" in mounts


def test_scratch_is_a_memory_tmpfs_for_ingest_and_small_for_erase(
    deployments: dict[str, dict],
) -> None:
    def scratch(role: str) -> dict:
        return next(v for v in pod(deployments[role])["volumes"] if v["name"] == "scratch")[
            "emptyDir"
        ]

    assert scratch("ingest") == {"medium": "Memory", "sizeLimit": "4Gi"}
    assert scratch("erase") == {"sizeLimit": "256Mi"}


def test_probes_and_named_metric_ports(deployments: dict[str, dict]) -> None:
    for dep in deployments.values():
        c = pod(dep)["containers"][0]
        assert {p["name"]: p["containerPort"] for p in c["ports"]} == {
            "ops": 8080,
            "sdk-metrics": 9464,
        }
        assert c["livenessProbe"]["httpGet"] == {"path": "/live", "port": "ops"}
        assert c["readinessProbe"]["httpGet"] == {"path": "/ready", "port": "ops"}


def test_pod_monitor_is_off_by_default_and_scrapes_both_ports_when_on(full: list[dict]) -> None:
    off = render("-f", str(CHART / "ci-values.yaml"), "--set", "podMonitor.enabled=false")
    assert of_kind(off, "PodMonitor") == []
    (monitor,) = of_kind(full, "PodMonitor")
    assert [e["port"] for e in monitor["spec"]["podMetricsEndpoints"]] == ["ops", "sdk-metrics"]


def test_parse_runtime_class_is_a_value(deployments: dict[str, dict]) -> None:
    assert pod(deployments["ingest"])["runtimeClassName"] == "gvisor"
    assert "runtimeClassName" not in pod(deployments["erase"])


def test_network_policy_per_role_fails_closed(full: list[dict]) -> None:
    policies = {
        p["spec"]["podSelector"]["matchLabels"]["llm.bcbp/role"]: p
        for p in of_kind(full, "NetworkPolicy")
    }
    assert set(policies) == set(ROLES)
    for p in policies.values():
        assert p["spec"]["ingress"][0]["ports"] == [{"port": 8080}, {"port": 9464}]
        # nothing but DNS until egress rules are set
        assert len(p["spec"]["egress"]) == 1
        assert {e["port"] for e in p["spec"]["egress"][0]["ports"]} == {53}


def test_scaling_signal_is_the_work_queue(full: list[dict]) -> None:
    queues = {
        s["spec"]["scaleTargetRef"]["name"]: s["spec"]["triggers"][0]["metadata"]["taskQueue"]
        for s in of_kind(full, "ScaledObject")
    }
    assert queues == {
        "llm-ingestion-workers-ingest": "llm-ingestion",
        "llm-ingestion-workers-erase": "llm-ingestion-erase",
    }


def test_chart_refuses_to_render_without_its_required_values() -> None:
    with pytest.raises(subprocess.CalledProcessError):
        render()
