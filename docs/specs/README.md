# Detailed specifications

These specs refine [KODEMA.md](../../KODEMA.md) into implementation contracts. **MUST** identifies a required invariant; **SHOULD** identifies an implementation default that needs a recorded reason to change. Specifications describe target behavior. Check [S11](11-verification.md#cross-operation-scenarios) for the evidence required to claim it on a given revision.

Start with the [five work primitives](thread-rooted-primitives.md). Follow a change through [admission](03-admission.md#work-order), [thread ownership and handoff](06-shell-lifecycles.md#thr-01), [publication and recovery](thread-continuity.md), and [verification](11-verification.md#thread-continuity). The [wire contract](thread-continuity-contract.md) owns field names, limits, and fixtures.

| Spec | Scope | Main acceptance criteria |
|---|---|---|
| [S01 — Architecture and contracts](01-architecture.md) | Hexagonal control plane, contract waist, `apps/` isolation, ports, errors | 1, 10, 19, 20 |
| [S02 — Execution engine](02-kernel.md) | Ordered lifecycle, outputs, reconciliation, stop barriers | 1, 4, 6, 9, 12, 13, 16 |
| [S03 — Definitions and admission](03-admission.md) | Strict YAML, references, immutable snapshots, WorkOrder, settlement policy | 2, 11, 13, 14, 18, 22 |
| [S04 — Persistence and transactions](04-persistence.md) | Relational ownership, RLS, atomic commit units, receipts | 3, 4, 7, 12, 17, 18 |
| [S05 — Identity and authorization](05-identity-authorization.md) | Tokens, roles, verification, evidence matching | 5, 7, 19 |
| [S06 — Control-plane lifecycles](06-shell-lifecycles.md) | Executions, requests, threads, turns, inbox, configuration | 4, 16, 17, 18, 21, 22 |
| [S07 — Runtimes, workspaces, and secrets](07-runtime-secrets.md) | Materialization, container-runtime parity, adapters, keys, budgets, logs | 1, 6, 7, 9, 10, 11 |
| [S08 — Operations and events](08-operations-events.md) | Shared router, REST/MCP, stream, NATS, push | 3, 14, 15, 19, 21 |
| [S09 — Apps, workloads, and optional capabilities](09-userland.md) | Git, client/CLI, agents, recipes, gateways | 5, 8, 10, 14, 20, 22 |
| [S10 — Production and operations](10-production.md) | Environments, isolation, restore, retention | 6, 7, 9, 15, 20 |
| [S11 — Verification matrix](11-verification.md) | Unit, integration and operational evidence; AC trace | 1–22 |

## How to change a contract

1. State the user-visible promise in the product contract. Give a cross-operation invariant a stable ID in **one** owning spec; link to it from consumers.
2. Name the actor, the fact being protected, the transaction or service that owns it, and what a competing or repeated command observes. Define how existing snapshots, receipts or cursors are interpreted when the contract changes.
3. Add the shortest sequence that would violate the rule to the [verification matrix](11-verification.md#cross-operation-scenarios). Include the expected result, forbidden side effects and the environment needed to prove it.
4. Check the [route registry](../../api/routes.go), [wire codecs](../../api/operations.go), [generated schema](../../api/openapi.yaml), examples and runbooks for affected interfaces. Keep release-specific behavior distinct from targets.

## Reading historical references

Kernel, Shell, Userland and task mean Engine, Control Plane, Apps & Workloads and thread respectively. F02/C-KERNEL, C01/C-DOMAIN, C02/C-ADAPTER and C03/C-PUBLIC refer to the original contract bundles. K/P, I and Q identify package, integration and qualification work. The current [checks](../../Makefile) and [infrastructure suites](../runbooks/unified-test-suite.md) determine what runs today.
