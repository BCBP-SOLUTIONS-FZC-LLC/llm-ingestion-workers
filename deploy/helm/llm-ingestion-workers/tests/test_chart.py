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
    accounts -= {a for a in accounts if a.endswith("-replay")}  # the Jobs' own, no IRSA role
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


# The settings that belong to one role only (IWS-12, `llm_ingestion_workers.config.FOREIGN_SETTINGS`).
# They come from the role's own secret, never from the shared `env` value, which both roles read.
ROLE_BOUND = (
    "OPENBAO_ADDR", "OPENBAO_CA_FILE", "OPENBAO_AUTH_ROLE", "OPENBAO_TOKEN_FILE",
    "IAM_BASE_URL", "LEDGER_BUCKET",
)  # fmt: skip


def test_no_role_bound_setting_is_in_the_shared_env(deployments: dict[str, dict]) -> None:
    for dep in deployments.values():
        env = {e["name"] for e in pod(dep)["containers"][0]["env"]}
        assert env.isdisjoint(ROLE_BOUND), env & set(ROLE_BOUND)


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


def _memory(q: str) -> int:
    """A Kubernetes memory quantity in bytes (Ki, Mi, Gi only: all the chart uses)."""
    for suffix, factor in (("Gi", 1 << 30), ("Mi", 1 << 20), ("Ki", 1 << 10)):
        if q.endswith(suffix):
            return int(q.removesuffix(suffix)) * factor
    return int(q)


def test_memory_limit_equals_request_and_the_scratch_fits_inside_it(
    deployments: dict[str, dict],
) -> None:
    """LLD 13.3, W2.5: memory limit = request (the pod is never over-committed, so a node without
    swap cannot be asked to page it), and a memory-backed scratch counts against that limit."""
    for role, dep in deployments.items():
        res = pod(dep)["containers"][0]["resources"]
        assert res["requests"]["memory"] == res["limits"]["memory"], role
        scratch = next(v for v in pod(dep)["volumes"] if v["name"] == "scratch")["emptyDir"]
        if scratch.get("medium") == "Memory":
            assert _memory(scratch["sizeLimit"]) < _memory(res["limits"]["memory"]), role


def test_the_service_account_token_is_not_mounted_for_a_child_to_read(
    full: list[dict], deployments: dict[str, dict]
) -> None:
    """LLD 13.3 (IOQ-7): the token is IRSA's own projected one, never the default mount, on the
    account and on the pod; no volume of the pod is a projected service-account token."""
    for sa in of_kind(full, "ServiceAccount"):
        assert sa["automountServiceAccountToken"] is False
    for dep in deployments.values():
        assert pod(dep)["automountServiceAccountToken"] is False
        assert not [v for v in pod(dep)["volumes"] if "projected" in v]


def test_each_role_has_its_own_irsa_role_and_no_other_identity_is_shared(
    full: list[dict], deployments: dict[str, dict]
) -> None:
    """LLD 13.5, LI-7, W6.4 (chart side): two ServiceAccounts, two IRSA roles, two network
    policies, no secret in common. The database logins and the IAM policies are Platform's; the
    policy simulation is not here."""
    arn = {
        d["metadata"]["name"]: d["metadata"]["annotations"]["eks.amazonaws.com/role-arn"]
        for d in of_kind(full, "ServiceAccount")
        if not d["metadata"]["name"].endswith("-replay")
    }
    assert all(
        "annotations" not in d["metadata"]
        for d in of_kind(full, "ServiceAccount")
        if d["metadata"]["name"].endswith("-replay")
    ), "the replay Job's account has no IRSA role"
    assert len(arn) == 2 and len(set(arn.values())) == 2
    for role, dep in deployments.items():
        assert arn[pod(dep)["serviceAccountName"]].endswith(f"-{role}")
    selectors = {
        p["spec"]["podSelector"]["matchLabels"]["llm.bcbp/role"] for p in of_kind(full, "NetworkPolicy")
    }
    assert selectors == set(ROLES)


def test_no_irsa_annotation_is_rendered_without_a_role_arn() -> None:
    """The default has no ARN (Platform's to provision): no empty annotation, no guessed role."""
    docs = render(
        "-f", str(CHART / "ci-values.yaml"),
        "--set", "roles[0].serviceAccount.irsaRoleArn=", "--set", "roles[1].serviceAccount.irsaRoleArn=",
    )  # fmt: skip
    for sa in of_kind(docs, "ServiceAccount"):
        assert "annotations" not in sa["metadata"]


# ---- the nightly replay (LLD 17.2, W8.7) ------------------------------------------------------


@pytest.fixture(scope="module")
def replays(full: list[dict]) -> dict[str, dict]:
    return {c["metadata"]["labels"]["llm.bcbp/role"]: c for c in of_kind(full, "CronJob")}


def replay_pod(cron: dict) -> dict:
    return cron["spec"]["jobTemplate"]["spec"]["template"]["spec"]


def test_the_nightly_replay_is_off_by_default() -> None:
    off = render("-f", str(CHART / "ci-values.yaml"), "--set", "nightlyReplay.enabled=false")
    assert of_kind(off, "CronJob") == []


def test_each_role_replays_its_own_histories_with_its_own_identity(
    replays: dict[str, dict], deployments: dict[str, dict]
) -> None:
    """IWS-12: the Job of a role has its ServiceAccount, its certificate and its codec key, and
    none of the other role's, so it can decode only its own workflows. It does not take the role's
    secret (database, stores, key service, IAM): it reads histories and needs none of them."""
    assert set(replays) == set(ROLES)
    for role, cron in replays.items():
        p = replay_pod(cron)
        assert p["serviceAccountName"] == pod(deployments[role])["serviceAccountName"] + "-replay"
        job = {"spec": {"template": {"spec": p}}}
        role_secret = next(
            e["secretRef"]["name"]
            for c in pod(deployments[role])["containers"]
            for e in c["envFrom"]
        )
        assert secret_names(job) == secret_names(deployments[role]) - {role_secret}
        assert len(secret_names(job)) == 2 and not p["containers"][0].get("envFrom")
        env = {e["name"]: e["value"] for e in p["containers"][0]["env"]}
        assert env["WORKER_ROLE"] == role
        assert p["containers"][0]["command"][-5:-4] == ["replay-live"]


def test_the_replay_job_reads_and_never_acts(replays: dict[str, dict]) -> None:
    for cron in replays.values():
        p = replay_pod(cron)
        c = p["containers"][0]
        assert c["securityContext"]["readOnlyRootFilesystem"] is True
        assert p["securityContext"]["runAsNonRoot"] is True and p["automountServiceAccountToken"] is False
        mounts = {m["name"]: m.get("readOnly", False) for m in c["volumeMounts"]}
        assert mounts["codec-key"] is True and mounts["temporal-tls"] is True
        assert cron["spec"]["concurrencyPolicy"] == "Forbid"
        assert cron["spec"]["jobTemplate"]["spec"]["backoffLimit"] == 0
