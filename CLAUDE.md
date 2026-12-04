# CLAUDE.md

## Commit messages

Every commit uses [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/):

```
<type>(<optional scope>): <description>

<optional body>

<optional footers>
```

- **type** is one of:
  - `feat`: new library behaviour or API
  - `fix`: a bug fix
  - `test`: tests or test suites only (including `tarotest` contract suites)
  - `docs`: documentation only, including `docs/IMPLEMENTATION_PLAN.md`
  - `refactor`: a code change that neither fixes a bug nor adds a feature
  - `perf`: a performance improvement
  - `build`: Makefile, Dockerfile, compose, go.mod and other build tooling
  - `ci`: CI configuration
  - `chore`: anything else (repo housekeeping, submodule bumps)
- **scope** is optional; use it when it narrows things down, e.g. `local`,
  `tarotest`, `saga`, `store`, `errors`, `make`, `plan`.
- **description**: imperative mood, lowercase first letter, no trailing period,
  at most ~72 characters. When the commit implements a step of
  `docs/IMPLEMENTATION_PLAN.md`, end it with the step, e.g. `(step 7.4)`.
- **body**: explain what changed and why, wrapped at ~72 columns.
- **breaking changes**: add `!` after the type/scope (`feat(store)!: ...`) and a
  `BREAKING CHANGE:` footer describing the migration.

Examples:

```
feat(saga): add saga event handler (step 7.4)
fix(tarotest): name a case by any call's first argument (step 4.13)
docs(plan): add step 4.18, the lease store
build(make): fold ./dev into the Makefile
```
