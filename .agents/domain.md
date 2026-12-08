# Domain Docs

How the engineering skills should consume this repo's domain documentation when exploring the codebase.

## Paths in this repo

The skills default to `docs/adr/` for ADRs. **This repo overrides that:** `docs/` is the source of the published MkDocs site, so ADRs live in **`.agents/adr/`** instead. Wherever a skill says `docs/adr/`, read and write `.agents/adr/`. Never create ADRs or other agent-facing files under `docs/`.

## Before exploring, read these

- **`GLOSSARY.md`** at the repo root.
- **`.agents/adr/`**: read ADRs that touch the area you're about to work in.

If any of these files don't exist, **proceed silently**. Don't flag their absence; don't suggest creating them upfront. The `/domain-modeling` skill (reached via `/grill-with-docs` and `/improve-codebase-architecture`) creates them lazily when terms or decisions actually get resolved.

## File structure

This is a single-context repo: `checkita-core` and `checkita-api` share one domain language, so there is one glossary and one ADR directory.

```
/
├── GLOSSARY.md
├── .agents/
│   ├── adr/
│   │   ├── 0001-some-decision.md
│   │   └── 0002-another-decision.md
│   ├── domain.md
│   ├── issue-tracker.md
│   └── triage-labels.md
├── checkita-core/
├── checkita-api/
└── docs/                 ← published MkDocs site; not for agent docs
```

## Use the glossary's vocabulary

When your output names a domain concept (in an issue title, a refactor proposal, a hypothesis, a test name), use the term as defined in `GLOSSARY.md`. Don't drift to synonyms the glossary explicitly avoids.

If the concept you need isn't in the glossary yet, that's a signal: either you're inventing language the project doesn't use (reconsider) or there's a real gap (note it for `/domain-modeling`).

## Flag ADR conflicts

If your output contradicts an existing ADR, surface it explicitly rather than silently overriding:

> _Contradicts ADR-0007 (event-sourced orders), but worth reopening because…_
