# Issue tracker: Linear

Issues and specs for this repo live in Linear, in the team with key `MID`, under the
`midwest_mainline` project. Use the Linear MCP tools for all operations. Nothing is filed as a
GitHub issue.

File only in `MID`. The workspace's other team (`LIA`) syncs both ways with another
repository's GitHub issues, so an issue created there can appear on that repository.

## Conventions

- **Create an issue**: `save_issue` with `team: "MID"`, `project: "midwest_mainline"`, a title,
  a Markdown description, a label (`Feature`, `Bug` or `Improvement`) and a priority. Search
  with `list_issues` first so it isn't a duplicate.
- **Read an issue**: `get_issue` with the identifier (`MID-12`), then `list_comments` for the
  discussion, which `get_issue` leaves out.
- **List issues**: `list_issues` with `team: "MID"` and `state`, `label` or `query` filters;
  follow the cursor while `hasNextPage` is true.
- **Comment on an issue**: `save_comment`.
- **Apply / remove labels**: `save_issue` with `addLabels` / `removeLabels` (`labels` replaces
  the whole set). A label the team doesn't have yet is made with `create_issue_label`.
- **Close**: `save_comment` saying why, then `save_issue` with `state: "Done"` (or
  `"Canceled"` for work that won't happen).

A commit or pull request that mentions `MID-<n>` is how code is tied to an issue; write the
identifier in the commit message.

## Pull requests as a triage surface

**PRs as a request surface: no.** _(Set to `yes` if this repo treats external PRs as feature requests; `/triage` reads this flag.)_

Pull requests still live on GitHub (`gh pr view <number> --comments`, `gh pr diff <number>`).

## When a skill says "publish to the issue tracker"

Create a Linear issue in `MID`.

## When a skill says "fetch the relevant ticket"

`get_issue` with its identifier, then `list_comments`.

## Wayfinding operations

Used by `/wayfinder`. The **map** is a single issue with **child** issues as tickets.

- **Map**: a single issue labelled `wayfinder:map`, holding the Notes / Decisions-so-far / Fog body.
- **Child ticket**: a sub-issue of the map (`save_issue` with `parentId`). Labels: `wayfinder:<type>` (`research`/`prototype`/`grilling`/`task`). Once claimed, the ticket is assigned to the driving dev.
- **Blocking**: Linear's issue relations: `save_issue` with `blockedBy` (or `blocks` from the other side). A ticket is unblocked when every blocker is Done or Canceled.
- **Frontier query**: `list_issues` with `parentId` set to the map and an open state; drop any with an open blocker or an assignee; first in map order wins.
- **Claim**: `save_issue` with `assignee: "me"`, the session's first write.
- **Resolve**: `save_comment` with the answer, then `save_issue` with `state: "Done"`, then append a context pointer to the map's Decisions-so-far.
