---
name: DevOps
description: 打包、构建交付、部署发布、服务器与凭据安全运维工程经验规范。当处理应用打包/安装器发布、服务部署与配置热重载、SSH/TLS 证书/DNS 代理排查或生产环境边界控制时调用。
---

# 运维、发布与基础设施安全工程规范 (DevOps & Release Engineering)

- Before touching production-like assets, make the operational boundary explicit: target service, host/port, data root, artifact path/version, process owner, and stop/rollback path.
- Before installing or generating an SSH key, inventory local identities and fingerprint-match them against the target account’s existing `authorized_keys`; filenames, comments, and `known_hosts` do not prove key ownership or host binding. If an existing matching key works, do not modify `authorized_keys`.
- Treat packaging/build/deploy as delivery operations: run approved packaging or service commands, verify operational readiness, and distinguish delivery/environment failures from code or product logic defects before changing business code.
- For configuration or environment updates, distinguish source templates, installed runtime files, and in-process state; do not describe a change as hot-applied until the service’s actual reload mechanism, watcher, or restart requirement is verified.
- Never stage a credential through a shared or default-permission path such as `/tmp` and assume a later `chmod` makes it safe. Generate it directly in the final root-only path under `umask 077`, or transfer into an already root-only directory; if any staging copy was group/world-readable, invalidate and rotate the credential instead of merely tightening permissions.
- Before adding a certificate client or renewal hook on a multi-service host, inventory existing ACME clients, cron entries, systemd timers, domain ownership, and deploy hooks. Keep each certificate automation boundary independent and verify renewal restarts only its owning service.
- A DNS query that names an explicit resolver can still be intercepted by a local TUN or transparent proxy. Treat public DNS as verified only when an independent network or remote host obtains the expected answer from public resolvers.
- A server `fullchain.pem` is the chain presented by the server, not necessarily a client trust anchor. For hostname/TLS smoke tests, use the system root store and explicit SNI; do not mistake a trust-store construction error for a bad deployed certificate.
- After installing packages on a shared production host, compare pre/post service PIDs, listeners, and active states because package hooks may restart or defer-restart unrelated services even when the requested package is narrowly scoped.
- When learning, preserve only behavior-changing operational judgment that is not already mandated by higher-level instructions; avoid restating role prompts, lifecycle rules, project facts, logs, or AGENTS.md contents.
- Before rebuilding a desktop installer package, back up only the previous installable Setup/installer artifact into a single last-known-good rollback slot and overwrite that slot on each rebuild so users can reinstall if the new package fails. Do not create timestamped historical backup chains, and do not treat full multi-file release archives as required unless the user asks. Product-specific Setup filename and backup path belong in project memory, not this general skill.

## Delivery & Safety Checklist (select only items applicable to the current task)

- [ ] **Operational Boundary Explicit**: Target service, host/port, data root, artifact path/version, process owner, and stop/rollback path are confirmed before touching production-like assets.
- [ ] **Credential & Key Hygiene**: No secret is staged in shared/world-readable paths (e.g., `/tmp`); existing SSH keys, ACME clients, cron/systemd timers, and deploy hooks are inventoried before changes.
- [ ] **Real Reload & Readiness Verified**: Distinguished source templates, installed runtime files, and in-process state; verified actual reload/restart behavior and post-deploy readiness rather than assuming hot-apply.
- [ ] **Side-Effect & Network Verification**: Compared pre/post service PIDs and listeners after package installs; verified TLS via system root store with explicit SNI and public DNS independently of local proxy/TUN.
- [ ] **Long-Term Operational Facts Synced**: Updated project operational memory (e.g., `.agent/05-ops-and-env/` or `06-test-env`) when long-term host, port, rollback slot, or runtime boundaries changed, without persisting one-off logs or credentials.
