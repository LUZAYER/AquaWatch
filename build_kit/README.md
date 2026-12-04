# NeuraHack 2026 Final — Build Kit

Markdown kit for building the **Water Loss & Leak Prioritization Command Platform** (working name: **AquaWatch**).
Drop this folder into the repo root. Start your coding agent (Claude Code) and say: *"Read CLAUDE.md and begin Phase 0."*

| File | Purpose |
|---|---|
| `CLAUDE.md` | Master rules. Read first. Hard constraints, stack, phases, definition of done. |
| `docs/01-CHALLENGE.md` | The brief distilled: rubric, scenarios, data facts, traps. |
| `docs/02-ARCHITECTURE.md` | Diagram, modules, data model, API. |
| `docs/03-INTELLIGENCE.md` | 4 roles, fusion policy, ranking, confidence, fallbacks, `policy.yaml`. |
| `docs/04-DATA.md` | Ingest rules, quirks, history generator, data-note template. |
| `docs/05-UI.md` | Operator UI spec and design system. |
| `docs/06-OPS.md` | Deploy, observability, resilience, load test. |
| `docs/07-DEMO.md` | Scenario acceptance tests, B+C demo script, pre-demo checklist. |
| `.claude/agents/*` | 5 sub-agents: ingest, intelligence, ui, ops, qa-auditor. |
| `.claude/skills/*` | 4 skills: scenario-replay, fusion-policy, safe-wording, operator-ui. |

Principle for everything: **minimal surface, complete information, honest uncertainty.**
