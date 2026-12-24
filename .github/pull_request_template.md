## Description
Provide a clear description of the changes.

---

## Type of Change
- [ ] Bug fix
- [ ] New feature
- [ ] Refactor
- [ ] Documentation
- [ ] Test
- [ ] Breaking change
- [ ] Workflow change (replay-safe: patched, or a new workflow type)
- [ ] Engine bump (the pin in `ingestion/pyproject.toml`)
- [ ] Helm chart or Dockerfile

---

## Testing
- [ ] Unit and architecture tests added or updated (`make test`, `make arch`)
- [ ] Integration tests run on a real Temporal dev server (`make test-ci`)
- [ ] Replay suite passes for every shipped workflow version (`make replay`) when a workflow changed
- [ ] Chart checked (`make chart-check`) when the chart changed

---

## Checklist

### Code Quality
- [ ] Formatted (`make fmt-check`), linted (`make lint`), type-checked (`make typecheck`)
- [ ] No debug logs or commented-out code
- [ ] No secrets, keys or DSNs hardcoded; no document content, id or tenant in a log field, metric label or span attribute
- [ ] `CHANGELOG.md` updated (changes under `ingestion/src/`, `deploy/` or the `Dockerfile`)

### Replay and versioning
*Complete only when a workflow or an activity signature changed.*
- [ ] Recorded histories still replay; no recorded history was re-recorded to make a replay pass
- [ ] Workflow and activity names, and the order of commands, unchanged or patched (IWV-2, IWV-4)

### Documentation
- [ ] Ingestion Workers LLD, `docs/build-tracker.md` and `docs/module-map.md` updated if layering, flows or evidence changed

---

## Related Issue
Closes #<issue-id>

---

## Deployment Notes
Anything operators need to know (new settings, chart values, queue changes, rollout order).
