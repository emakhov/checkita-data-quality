## Agent skills

Agent-facing configuration lives in `.agents/`, not in `docs/`: `docs/` is the source of the published MkDocs site, so nothing meant only for agents goes there.

### Issue tracker

Issues are tracked in Linear: team `LOC` (Local Development), project "Checkita", through the Linear MCP connector. GitHub Issues are not used. See `.agents/issue-tracker.md`.

### Triage labels

The five default triage labels, unchanged: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `.agents/triage-labels.md`.

### Domain docs

Single-context: one `GLOSSARY.md` at the repo root and ADRs in `.agents/adr/` (not the skills' default `docs/adr/`), both created lazily. See `.agents/domain.md`.
