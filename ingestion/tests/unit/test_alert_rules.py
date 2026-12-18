"""W8.1, W8.2: the alert rule files only name metrics the registry documents, every runbook they
point at exists, and every alert of LLD 14.5 is either written or said not to be (no YAML parser:
the files are read as text).

The lint itself is the real ``promtool`` (``make rules-check``, Docker).
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
ALERTS = ROOT / "deploy" / "alerts"
REGISTRY = (ROOT / "docs" / "observability" / "metric-registry.md").read_text()
RULES = sorted(ALERTS.glob("*.rules.yml"))
METRIC = re.compile(r"\b((?:llm_ingestion_workers|temporal|platform)_[a-z0-9_]+)")
SERIES_SUFFIXES = ("_bucket", "_count", "_sum")


def names_in(text: str) -> set[str]:
    out = set()
    for n in METRIC.findall(text):
        for s in SERIES_SUFFIXES:
            n = n.removesuffix(s)
        out.add(n)
    return out


def code_of(path: Path) -> str:
    """The file without its comments and annotation text, which may name things in prose."""
    return "\n".join(ln for ln in path.read_text().splitlines() if not ln.lstrip().startswith("#"))


def test_there_are_two_rule_files() -> None:
    assert [p.name for p in RULES] == [
        "llm-ingestion-service.rules.yml",
        "llm-ingestion-workers.rules.yml",
    ]


def test_every_metric_in_a_rule_is_in_the_registry_doc() -> None:
    for path in RULES:
        used = names_in(code_of(path))
        assert used, path.name
        missing = {n for n in used if f"`{n}`" not in REGISTRY and f"`{n}_" not in REGISTRY}
        assert not missing, f"{path.name} reads {sorted(missing)}, which docs/observability lacks"


def test_a_name_the_doc_does_not_list_is_found() -> None:
    assert names_in("rate(llm_ingestion_workers_nothing_total[5m])") == {
        "llm_ingestion_workers_nothing_total"
    }
    assert "`llm_ingestion_workers_nothing_total`" not in REGISTRY


def test_every_workers_runbook_a_rule_names_exists() -> None:
    wanted = {m for p in RULES for m in re.findall(r"runbook: (RB-W\d+)", p.read_text())}
    assert wanted, "no rule names a workers runbook"
    for rb in wanted:
        assert list((ROOT / "docs" / "runbooks").glob(f"{rb}-*.md")), rb


def test_all_ten_runbooks_exist_one_file_per_id() -> None:
    for n in range(1, 11):
        assert len(list((ROOT / "docs" / "runbooks").glob(f"RB-W{n}-*.md"))) == 1, n


def test_each_alert_of_the_lld_is_written_or_listed_as_not_written() -> None:
    written = "".join(p.read_text() for p in RULES)
    not_written = REGISTRY.split("## Alerts not written", 1)[1]
    for alert in ("IWAL-1", "IWAL-2", "IWAL-4", "IWAL-6", "AL-2", "AL-3", "AL-6", "AL-8"):
        assert f"alert_id: {alert}" in written, alert
    for alert in ("IWAL-3", "IWAL-5", "AL-1"):
        assert f"alert_id: {alert}" not in written and f"**{alert}**" in not_written, alert


def test_every_rule_carries_an_alert_id_a_severity_and_a_runbook() -> None:
    for p in RULES:
        text = p.read_text()
        assert text.count("- alert:") == text.count("alert_id:") == text.count("severity:")
        assert text.count("- alert:") == text.count("runbook:")
