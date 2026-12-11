---
name: aistock-research-hub
description: "Operate AIstock Research Hub research and engineering trees through the shared local hub_cli.py. Use for tree or node reads and updates, tombstones, telemetry, reviews, and supported Codex or Antigravity task dispatch."
---

# AIstock Research Hub

Use the existing Research Hub CLI for both Codex and Antigravity. The sole AIstock development authority is `docs/standards/aistock_development_standard_v1.5_20260523.md`. Use `.codex/skills/aistock-task-router/SKILL.md` for the underlying task's workflow. A Hub node records the work and its evidence. It does not grant source, runtime, database, model-use, or dispatch authorization.

## Connect and inspect

The shared client `F:\Dev\AIstock_research_hub\scripts\hub_cli.py` connects to `http://127.0.0.1:8765` with `trust_env=False`. Use that loopback origin in the current process. Do not read or print `auth.json`, `secrets/`, or handshake credentials.

```powershell
$hubCli = 'F:\Dev\AIstock_research_hub\scripts\hub_cli.py'
$env:AISTOCK_HUB_URL = 'http://127.0.0.1:8765'
python $hubCli trees
python $hubCli tombstones
python $hubCli telemetry
python $hubCli graph --tree-id tree_aistock_arch_v1 --compact
```

Use `node --node-id '<node_id>'` to inspect status, effective roles, evidence, and reviews. Check tombstones before proposing a research branch and review the current parent, tree kind, and routing policy before an update. Use `health` for bridge status. If `agy_bridge.connected` is false, the Antigravity operator can run `sync-session` from the authorized Antigravity session.

## Write trees and reviews

Use the same commands and identifiers on either client. Use `python $hubCli <command> --help` for the installed CLI's options.

| Operation | Commands and behavior |
| --- | --- |
| Research and engineering trees | `create-tree` and `update-tree` manage tree metadata, automation mode, and routing policy. |
| Nodes and edges | `create-node` accepts a parent, edge condition, routing and contract data. `patch-node` updates the current node or returns a copy-on-write fork for finalized evidence. Capture the returned node ID. `quick-idea` captures an engineering idea under an architecture module. |
| Stage and review evidence | `action` and `submit-review` advance supported states and record verdicts. They can trigger external dispatch by default. Use `--no-dispatch` for an authorized state update without external dispatch. Use the node's declared receipt paths when returning stage evidence. |
| Planning debate | `discuss` may invoke models and record a new branch. Apply the existing task authorization before invoking it. |

JSON options such as `--contract-json`, `--eng-meta-json`, `--findings-json`, and `--metrics-json` accept inline JSON or an `@file` reference. Read back the node or graph after a write and retain the actual tree, node, stage, and evidence IDs.

## Dispatch and verify delivery

The shared `dispatch` command accepts `--target codex|antigravity` and `--role executor|auditor`. Use the agreed target and inspect the current node and bridge health before dispatch.

```powershell
python $hubCli dispatch --node-id '<research_node_id>' --target antigravity --role executor
python $hubCli dispatch --node-id '<research_node_id>' --target codex --role auditor --stage PREFLIGHT_AUDIT
```

- Research dispatch supports either peer in either role. Use `--executor-name` if the agreed executor differs from the default and the Hub recognizes its identifier. A Codex read-only audit starts asynchronously and records a `COMMENT` when it returns.
- In the current Hub, engineering `dispatch_implement` calls the Antigravity gateway for Gemini executors. A Codex executor gets a node state transition. Engineering `submit_code_review` updates the node state for either auditor. Treat those state-only paths as handoffs that still need actual delivery and a review receipt.
- `dispatch --dry-run` still patches roles and applies a node action. It only suppresses the external dispatch. Use read commands for live connectivity validation.
- Check the returned node telemetry and the receiver's acknowledgment or receipt separately. A CLI exit of zero or a node status alone confirms neither delivery nor completion. If a request fails mid-dispatch, read back the roles and state before considering a retry.
