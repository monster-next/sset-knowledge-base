# Copilot setup guide for the SSET team

Sets up the shared SSET skills and agents on your machine so Copilot uses them by default. Takes about 10 minutes.

> **For Copilot:** if a user asks you to "set up SSET Copilot" from this file, run the steps in order, one command at a time, and verify each step. Do not change permission or trusted-folder settings yourself; tell the user what to add (step 6). Ask before overwriting an existing `copilot-instructions.md`.

## What you get
| Asset | Location in this repo | Purpose |
|---|---|---|
| `master-task-orchestrator` (skill) | `copilot/skills/` | Default entry point: clarifies intent, defines acceptance criteria, routes to specialists, verifies outputs |
| `sset-pr-review` (skill) | `copilot/skills/` | PR review against the ticket and SSET pipeline impact |
| `principal-enterprise-solution-architect` (skill) | `copilot/skills/` | Candid architecture sparring partner |
| `sset-analyst` (agent) | `copilot/agents/` | Read-only analysis and planning |
| `sset-dev` (agent) | `copilot/agents/` | Say "dev": plan, approval, TDD, impact check, self-review, PR |
| `sset-qa-automation` (agent) | `copilot/agents/` | Test design, automated tests, verification |
| `lessons-learned.md` | `copilot/` | Shared self-learning memory read before and updated after every ticket |

## Prerequisites
- GitHub Copilot app or CLI, signed in with your Monster GitHub account.
- `git` and `gh` installed; `gh auth login` done.
- Read access to `monster-next/sset-knowledge-base` (write access only if you will propose lessons).

## Steps (Windows PowerShell)

### 1. Clone the knowledge base
Pick a stable folder and use it in all later steps.
```powershell
$KB = "$env:USERPROFILE\source\sset-knowledge-base"
git clone https://github.com/monster-next/sset-knowledge-base.git $KB
```
If it already exists: `git -C $KB pull`.

### 2. Install the skills
```powershell
$dest = "$env:USERPROFILE\.copilot\skills"
New-Item -ItemType Directory $dest -Force | Out-Null
Copy-Item "$KB\copilot\skills\*" $dest -Recurse -Force
Get-ChildItem $dest -Name
```
Expected: `master-task-orchestrator`, `principal-enterprise-solution-architect`, `sset-pr-review` (plus `README.md`).

### 3. Install the agents
```powershell
$dest = "$env:USERPROFILE\.copilot\agents"
New-Item -ItemType Directory $dest -Force | Out-Null
Copy-Item "$KB\copilot\agents\*.agent.md" $dest -Force
Get-ChildItem $dest -Name
```
Expected: `sset-analyst.agent.md`, `sset-dev.agent.md`, `sset-qa-automation.agent.md`.

### 4. Set the standing instructions
Create or merge `%USERPROFILE%\.copilot\copilot-instructions.md` with the content below. If the file exists, append the sections rather than replacing it. Replace `<KB path>` only if you cloned somewhere else.
```markdown
# Personal standing instructions

## Default entry point (every new chat)
At the start of every new chat, and for every non-trivial request, use the `master-task-orchestrator` skill first: clarify intent, define acceptance criteria, route to the right skill/agent, and verify outputs before replying. Trivial one-step questions can be answered directly.

## SSET context (always)
All work relates to the SSET pipeline and its downstream systems unless I say otherwise. Before answering, ground yourself in the `sset-knowledge-base` repo (https://github.com/monster-next/sset-knowledge-base; local clone: <KB path>): `README.md`, `sset-architecture.md`, `external-dependencies.md`, `repository-inventory.md`, `jobads-dotnet-services-architecture.md`, and `copilot/lessons-learned.md`. Documentation, plans and analysis go in that repo, never in a component repo.

## Skills and agents
Source of truth: `sset-knowledge-base/copilot/`; local copies in `~/.copilot/skills` and `~/.copilot/agents`. Every skill/agent has a self-learning loop: read `lessons-learned.md` first, propose lessons back via a small docs PR afterwards.
- Design and architecture decisions: `principal-enterprise-solution-architect`
- Analysis and planning: `sset-analyst`
- "dev": `sset-dev` (plan, approval, TDD, then self-review before PR)
- QA / tests: `sset-qa-automation`

## Code and PR reviews
Whenever I ask you to review a PR, diff, branch or code change, always use the `sset-pr-review` skill first and follow its procedure, checklist and output template. Review only; do not approve, comment on GitHub, or merge unless I explicitly ask.
```

### 5. Clone the component repos you work on (optional but recommended)
Repos are listed in `repository-inventory.md`. Example:
```powershell
cd "$env:USERPROFILE\source"
gh repo clone monster-next/kosmos-message-hydration
```
Start Copilot sessions from the repo you are changing so its files count as the working directory.

### 6. Reduce permission prompts (you do this manually)
Copilot asks for approval to read paths outside the current session folder. Add trusted folders in `%USERPROFILE%\.copilot\config.json` under `trustedFolders` (JSON; mind the commas and escaped backslashes), for example:
```json
"C:\\Users\\<you>\\source\\sset-knowledge-base",
"C:\\Users\\<you>\\.copilot\\skills",
"C:\\Users\\<you>\\.copilot\\agents"
```
Add only folders you trust. Alternatively choose "always allow" when prompted. Avoid trusting broad parents such as your whole `source` folder unless you accept the risk.

### 7. Verify
Open a **new** chat and try each:
1. "Who consumes `visitor_uid` in the SSET pipeline?" -> expect the orchestrator, the KB used, and an acceptance-criteria checklist.
2. "Review PR <url>" -> expect `sset-pr-review` output (verdict, findings table, pipeline impact).
3. "dev <ticket>" -> expect `sset-dev` to present a plan and **stop for your approval** before any code.
4. "Design question: ..." -> expect a candid architect-style answer with trade-offs and failure modes.

If a step doesn't behave as described, see Troubleshooting and tell the owners (below).

## Keeping up to date
```powershell
git -C $KB pull
Copy-Item "$KB\copilot\skills\*" "$env:USERPROFILE\.copilot\skills" -Recurse -Force
Copy-Item "$KB\copilot\agents\*.agent.md" "$env:USERPROFILE\.copilot\agents" -Force
```
Do this weekly, or when a lessons/skill PR is merged.

## Using it day to day
- **Default:** just ask; the orchestrator routes. Simple questions are answered directly.
- **Say "dev"** for implementation: approve the plan, then it works test-first, follows existing patterns without optimizing, checks cross-system impact, comments the "why", self-reviews, and verifies before any PR.
- **Reviews:** "review PR #N" always uses `sset-pr-review`; it never approves or merges unless you say so.
- **Never** paste secrets or customer data into chats.

## Self-learning loop
After a ticket, if you learned something reusable (a pattern, cross-system gotcha, recurring review finding, test tip), let Copilot propose an entry for `copilot/lessons-learned.md`. Raise it as a small docs-only PR to `sset-knowledge-base` and have a teammate review it. Do not edit installed skill files locally; change them via PR so everyone benefits.

## Troubleshooting
| Symptom | Check |
|---|---|
| Skill/agent not used | Open a new chat; confirm files exist at the paths in steps 2-3 and the instructions file in step 4 |
| Keeps asking to read paths | Step 6 trusted folders, or choose "always allow" |
| Orchestrator on trivial questions | Say "just answer directly" for that chat |
| Stale behavior | Run "Keeping up to date" |
| `gh`/`git` auth errors | `gh auth status`; re-run `gh auth login` |

## Owners and feedback
Questions or improvements: raise an issue or PR in `sset-knowledge-base`.
