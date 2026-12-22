# BMAD-METHOD Setup

This repository has [BMAD-METHOD](https://github.com/bmad-code-org/BMAD-METHOD) installed to
support structured, agentic project planning: generating PRDs, architecture docs, and
epics/stories from this knowledge base using a repeatable, team-shareable workflow.

## What is BMAD?

BMAD (Breakthrough Method of Agile AI-Driven Development) is an open-source framework that
packages a set of AI "skills" and agent personas (analyst, PM, architect, UX designer, senior
engineer) around a defined planning → build → review workflow. Instead of ad hoc prompting, each
skill follows a structured template and checklist so planning documents stay consistent across
contributors and sessions.

## How it's installed here

- **Installer used:** `npx bmad-method@6 install` (the v6 installer), **not** the newer v7
  `npx skills add` path. The v7 path clones BMAD-METHOD directly via git, and this sandboxed
  environment's git wrapper rejects that clone (`simple-git` refuses to run with the
  environment's `GIT_EXEC_PATH` / `core.fsmonitor` overrides present, and the governance layer
  does not allow clearing them). `bmad-method@6 install` fetches from the npm registry instead,
  which works here.
- **Modules installed:** `core` (shared runtime/scripts) and `bmm` (BMAD Method — the
  PRD/architecture/epics-and-stories planning workflow).
- **Coding tool target:** `github-copilot`, since this repo is driven by GitHub Copilot. This
  wires up:
  - `.agents/skills/` — 29 BMAD skills (e.g. `bmad-prd`, `bmad-architecture`,
    `bmad-create-epics-and-stories`, `bmad-build`, `bmad-help`, ...).
  - `.github/agents/` — 5 BMAD agent personas as Copilot custom agents (Analyst, PM, Architect,
    UX Designer, Senior Software Engineer).
- **Runtime/config:** `_bmad/` holds the shared runtime, module scripts, and generated
  `config.toml` (installer-managed, regenerated on every install/update). Durable overrides go in
  `_bmad/custom/config.toml` (team, committed) or `_bmad/custom/config.user.toml` (personal,
  already gitignored by `_bmad/custom/.gitignore`).
- **Output folder:** planning artifacts (briefs, PRDs, architecture docs, epics/stories) are
  written to `_bmad-output/`, organized per initiative.

### Config answers chosen

The install was run non-interactively (`-y`) with defaults, plus one explicit override:

| Setting | Value | Why |
| --- | --- | --- |
| `bmm.project_knowledge` | `docs` | This repo already keeps long-form knowledge as markdown at the repo root / in `docs/`; BMAD agents should read/write knowledge there rather than a new default folder. |
| Everything else | installer defaults | `user_name = BMad`, `communication_language = English`, `document_output_language = English`, `output_folder = _bmad-output`, `bmm.user_skill_level = intermediate`. |

### Known gap: Python / `uv`

BMAD's build-time skills (`bmad-build`, `bmad-build-auto`) shell out to Python via `uv run` and
will halt on activation until `uv` is on `PATH` in whatever environment runs them. `uv` and
Python 3.12 were installed on this machine during setup, but environment `PATH` propagation is
host-specific — if a fresh shell can't find `uv`/`python`/`node`, reinstall or add their install
directories to `PATH` before invoking build skills. Planning-only skills (PRD, architecture,
epics/stories) do not require `uv`.

## How to use it

Invoke BMAD skills in a Copilot session from this repo:

- **`bmad-help`** — not sure what to do? Ask this skill; it lists all installed BMAD skills and
  what each is for.
- **`bmad-project-context`** — run once after install (or after major repo changes) to set up/
  optimize this repo's `AGENTS.md` for BMAD agents.
- **PRD / architecture / planning workflow**, roughly in order:
  1. `bmad-brainstorming` / `bmad-forge-idea` — early idea shaping, optional.
  2. `bmad-product-brief` — short product brief.
  3. `bmad-prd` — full Product Requirements Document.
  4. `bmad-architecture` — technical architecture doc.
  5. `bmad-create-epics-and-stories` — break the PRD/architecture into epics and stories.
  6. `bmad-build` / `bmad-build-auto` — implementation workflow once stories exist (requires `uv`).
- **Custom agents** (persona-driven): `bmad-agent-analyst` (Mary), `bmad-agent-pm` (John),
  `bmad-agent-architect` (Winston), `bmad-agent-ux-designer` (Sally), `bmad-agent-dev` (Amelia) —
  available in `.github/agents/` as GitHub Copilot custom agents.

All generated planning documents land under `_bmad-output/` (per BMAD's installer defaults); keep
them committed so the team shares one source of truth.

## Updating

Re-run `npx bmad-method@6 install --directory . --modules bmm --tools github-copilot -y` (add
`--action update` if prompted) to pick up new BMAD releases. Prior install answers are reused as
defaults. When the v7 skills-based installer becomes usable in this environment, switch to
`npx skills add bmad-code-org/BMAD-METHOD/skills/core-tools --skill '*'` and
`npx skills add bmad-code-org/BMAD-METHOD/skills/method --skill '*'` followed by `/bmad setup`,
per BMAD's own docs.
