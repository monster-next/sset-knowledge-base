# Skills

Reusable Copilot skills for the SSET team. Each skill lives in `skills/<name>/SKILL.md`.

| Skill | Purpose |
|---|---|
| [sset-pr-review](sset-pr-review/SKILL.md) | Review a PR against its ticket and for impact on the SSET pipeline |
| [principal-enterprise-solution-architect](principal-enterprise-solution-architect/SKILL.md) | Candid principal-architect sparring partner for design and technology decisions at scale |
| [master-task-orchestrator](master-task-orchestrator/SKILL.md) | Routes complex requests to specialist skills/agents and audits outputs against acceptance criteria |

## Using a skill
- Copy the skill folder into `~/.copilot/skills/` (personal) or a repo's `.github/skills/` (shared), then invoke it by name, e.g. "use sset-pr-review on monster-next/kosmos-message-hydration#138".
- Or point Copilot at the file directly: "follow copilot/skills/sset-pr-review/SKILL.md for PR <url>".
