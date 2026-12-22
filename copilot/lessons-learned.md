# Lessons learned

Shared memory for the SSET skills and agents (`sset-pr-review`, `sset-analyst`, `sset-dev`, `sset-qa-automation`). They read this file before starting a ticket and add to it when they finish.

## How to add an entry
- One entry per lesson, newest at the top of its section. Keep each to 1-3 lines.
- Include: what happened (ticket key), the lesson, and the evidence (file:line or PR).
- Only add verified, reusable lessons. No secrets, no PII, no one-off trivia.
- Merge duplicates, correct entries that turned out wrong, and delete obsolete ones.
- Changes to this file go in `sset-knowledge-base` as a small docs-only PR, never in a component repo.

## Codebase patterns and conventions
<!-- e.g. "Hydration: tests use X; logging uses Y (file:line)" -->

## Cross-system dependencies and gotchas
<!-- e.g. "visitor_uid/visit_uid are dropped at jobs-sset-target-kosmos-lambda (PLAT-xxxx)" -->

## Review findings that recur
<!-- issues reviewers keep finding; add a check for them -->

## Testing and verification tips
<!-- how to run tests/build per repo, flaky areas, useful fixtures -->

## Process improvements
<!-- what slowed a ticket down and how to avoid it next time -->
