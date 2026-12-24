# Security Policy

## Supported Versions

No version has been released yet, so there is nothing to patch separately: fixes land on `main`.
This table is filled in when the first release is tagged (see `VERSIONING.md`).

## Reporting a Vulnerability

**Do not open a public GitHub issue for security vulnerabilities.**

Report it privately to the LLM team (the GitHub team `llm` of the BCBP-SOLUTIONS-FZC-LLC
organisation), by the channel your own team uses for security reports. Do not include real tenant
documents, keys or tokens in the report.

Include in your report:
- Description of the vulnerability and the affected component (a workflow, an activity, the payload codec, a ServiceAccount or secret, the chart)
- Steps to reproduce
- Potential impact (cross-tenant exposure, key or document disclosure, one role gaining the other's credentials, denial of service)
- Suggested fix or patch (if any)

## Scope

- **Two identities.** The ingest pod can unwrap document keys and never delete evidence; the erase pod can destroy evidence and never unwrap a key. Anything that lets one role read the other's secret, certificate, codec key or setting breaks this.
- **No content in Temporal history.** Workflow inputs, results, failures and heartbeats carry plain ids and codes only, and the payload codec encrypts what remains.
- **The parser sandbox host.** Pods give the engine's parse children a read-only root, no capabilities, a seccomp profile and a scratch volume.
- **Supply chain.** The image is built from the locked set on a base pinned by digest, scanned and signed.
