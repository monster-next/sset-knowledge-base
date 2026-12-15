# Agents

Custom Copilot agents for the SSET team. Each is a single file `agents/<name>.agent.md`.

| Agent | Use when you say | What it does |
|---|---|---|
| [sset-analyst](sset-analyst.agent.md) | "analyze", "investigate", "plan" | Read-only, evidence-backed analysis and implementation plans |
| [sset-dev](sset-dev.agent.md) | "dev" | Plan -> approval -> TDD -> follow existing patterns, no optimizations -> cross-system impact check -> run/verify -> independent self-review -> PR |
| [sset-qa-automation](sset-qa-automation.agent.md) | "qa", "test" | Test matrix and automated tests, runs them, reports defects |

Reviews use the [sset-pr-review](../skills/sset-pr-review/SKILL.md) skill.

## Installing
Copy the `*.agent.md` files into `~/.copilot/agents/` (personal) or a repo's `.github/agents/` (shared), then select the agent by name.
