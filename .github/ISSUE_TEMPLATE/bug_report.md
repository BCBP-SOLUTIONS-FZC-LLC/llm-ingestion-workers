---
name: Bug report
about: Report a defect in the Ingestion Workers (a workflow, an activity, the codec, the worker process or the chart)
title: '[BUG] '
labels: bug
assignees: ''
---

## Description
A clear description of the bug.

## Version
`github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers`, tag or commit SHA, and the engine tag it pins:

## Python version
`python --version`

## Environment
- [ ] Local dev
- [ ] CI
- [ ] Staging
- [ ] Production

## Affected area
- [ ] A workflow (`IngestVersionWorkflow`, `ReindexVersionWorkflow`, `EraseScopeWorkflow`, `PromotionCopyWorkflow`)
- [ ] An activity or its error mapping
- [ ] Task queues, worker bootstrap, probes
- [ ] Payload codec or failure converter
- [ ] Worker Deployment versioning, replay
- [ ] Metrics, logs or traces
- [ ] The Helm chart or the image

## Steps to reproduce
1.
2.
3.

## Expected behaviour
What you expected to happen.

## Actual behaviour
What actually happened. Include error codes and log output. Do not paste document content, ids,
keys or tokens.

```
paste relevant log output or error here
```

## Additional context
The Temporal namespace and queue, the peer involved, related issues.
