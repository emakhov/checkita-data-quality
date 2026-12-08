# Issue tracker: Linear

Issues and specs for this repo live as Linear issues, in the **Checkita** project of the **Local Development** team (key `LOC`, so issue identifiers look like `LOC-123`). Use the Linear MCP connector tools for all operations; there is no CLI.

GitHub Issues are **not** used: they are disabled on this fork, and nothing should be filed into the upstream `Raiffeisen-DGTL/checkita-data-quality` repo unless the user explicitly asks.

## Conventions

Tool names below are the Linear connector's tools (their full names carry a server prefix). Tools accept human-readable references: issue identifiers (`LOC-123`), team key (`LOC`), project name (`Checkita`), and `"me"` for the current user.

- **Create an issue**: `save_issue` with `team: "LOC"`, `project: "Checkita"`, `title`, and a Markdown `description`. Omit `id`. Always set the project, so issues from this repo stay together.
- **Read an issue**: `get_issue` with the identifier (add `includeRelations: true` to see blockers), then `list_comments` for the discussion. `get_issue` does not return comments.
- **List issues**: `list_issues` with `project: "Checkita"` plus `label`, `state`, `assignee` or `parentId` filters as needed. Results are paginated; follow `cursor` while `hasNextPage` is true.
- **Make an issue a sub-issue of a parent**: `save_issue` with `parentId: "LOC-<parent>"` (on create, or on update with `id`).
- **Blocking**: Linear's native blocking relations. `save_issue` with `blockedBy: ["LOC-<blocker>", ...]` on the blocked issue (append-only; `removeBlockedBy` to drop one). A ticket is unblocked when every blocker is in a completed or canceled state.
- **Comment on an issue**: `save_comment` with `issueId` and a Markdown `body`.
- **Apply / remove labels**: `save_issue` with `id` and `addLabels: [...]` / `removeLabels: [...]`. Do not use `labels`, which replaces the whole set. A label has to exist before it can be applied; create a missing one with `save_issue_label` on team `LOC`.
- **Close**: post the explanation with `save_comment`, then `save_issue` with `id` and `state: "Done"`. For work that will not be done, use `state: "Canceled"`; for a duplicate, set `duplicateOf` instead.

Statuses on the `LOC` team: `Backlog`, `Todo`, `In Progress`, `In Review`, `Done`, `Canceled`, `Duplicate`. Check before creating: search with `list_issues` (`query`) so an existing issue is not duplicated.

## Pull requests as a triage surface

**PRs as a request surface: no.** Linear has no pull requests, and this fork's PRs are not a request queue.

## When a skill says "publish to the issue tracker"

Create a Linear issue in the Checkita project, as in **Create an issue** above.

## When a skill says "fetch the relevant ticket"

Read it as in **Read an issue** above. The user will normally pass the identifier (`LOC-123`) or the issue URL.

## Wayfinding operations

Used by `/wayfinder`. The **map** is a single issue with **child** issues as tickets.

- **Map**: a single issue labelled `wayfinder:map`, holding the Notes / Decisions-so-far / Fog body.
- **Child ticket**: a sub-issue of the map (`parentId` set to the map), with a label `wayfinder:<type>` (`research`/`prototype`/`grilling`/`task`). Once claimed, the ticket is assigned to the driving dev.
- **Blocking**: see **Blocking** under Conventions.
- **Frontier query**: `list_issues` with `parentId: "<map>"`, keep the ones that are open (status type `backlog` or `unstarted`) with no assignee, then drop any that `get_issue` (`includeRelations: true`) shows as blocked by an open issue. First in map order wins.
- **Claim**: `save_issue` with `id` and `assignee: "me"`, the session's first write.
- **Resolve**: `save_comment` with the answer, then `save_issue` with `state: "Done"`, then append a context pointer (gist + link) to the map's Decisions-so-far using `save_issue` with a `patch` on the map's description.
