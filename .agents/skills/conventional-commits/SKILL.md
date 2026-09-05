---
name: conventional-commits
description: Write and amend git commit messages in this repository using Conventional Commits. Use when committing changes, rewriting commit messages, preparing release history, or reviewing proposed commit messages; do not use for non-git prose unless the user asks for commit-message wording.
---

# Conventional Commits

Use Conventional Commits for all repository commits and commit-message rewrites.

## Format

Use this shape:

```text
<type>(optional-scope): <description>
```

Examples:

```text
feat(tasks): add fishing bite detector
fix(config): launch How to Fish through Steam path
docs(agents): add conventional commits skill
chore(deps): update ok-script requirement pins
```

## Message Rules

- Use a lowercase type.
- Keep the description short, imperative, and specific.
- Do not end the subject with a period.
- Add a scope when it clarifies the touched area; omit it when the change is broad.
- Use `!` after the type or scope only for a breaking change, and include a body explaining the break.
- Prefer a body for any non-trivial change. Use the subject line as the headline, then add a blank line and a short body that explains what changed and why.
- In the body, summarize the meaningful file groups, behavior changes, setup notes, or follow-up steps in plain language.
- Keep single-line commits only for tiny edits where extra context would not help.

Common types:

- `feat`: user-visible capability or automation behavior.
- `fix`: bug fix or incorrect behavior correction.
- `docs`: documentation, agent instructions, README, or guides.
- `test`: tests, fixtures, or test infrastructure.
- `refactor`: internal restructuring without behavior change.
- `perf`: performance improvement.
- `style`: formatting-only change.
- `build`: packaging, dependency resolution, or build tooling.
- `ci`: CI workflow or automation pipeline.
- `chore`: maintenance that does not fit the above.
- `revert`: revert a previous commit.

Useful scopes in this project include `config`, `tasks`, `vision`, `input`, `docs`, `agents`, `i18n`, `deps`, `build`, and `release`.

## Commit Workflow

Before creating a commit, inspect the intended changes:

```powershell
git status --short
git diff --stat
git diff
```

Stage and commit only the changes that belong to the user's requested task. Preserve unrelated user changes instead of folding them into the commit.

For a normal commit:

```powershell
git add <intended paths>
git commit -m "type(scope): description"
```

For a message with detail:

```powershell
git commit -m "type(scope): description" -m "Short explanation of what changed.\n\n- changed X\n- updated Y\n- kept Z"
```

For rewriting only the most recent commit message when the tree is otherwise clean:

```powershell
git commit --amend -m "type(scope): description"
```

If there are staged changes during an amend, remember that Git will include them in the amended commit. Unstage or commit separately unless the user explicitly wants the content folded into the previous commit.
