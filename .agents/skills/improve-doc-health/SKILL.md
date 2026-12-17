---
name: improve-doc-health
description: >
  Checks and improves the content of the `docs/` folder. This skill both improves the content
  of this folder (e.g. fixing grammar), and verifies that the content matches
  the rest of the repository (e.g. that designs match the implementation).
---

# Improve doc health

This skill aims at improving the quality of the `docs/` folder. It does not
update any content outside of this folder.

Read [/docs/README.md](/docs/README.md) as it describes the expected content.

It performs a series of verification and when it finds an issue, report it and
if possible fix it. Issues that can be resolved by touching the content of docs/
are fixed, otherwise they are only reported to the user in the final report.

Fix issues when you can by creating a
`extensible-workload-autoscaler-code-health` git worktree and creating a
branch per group of issues that belong together (e.g. typos and grammar fixes
in related files should belong to the same branch). The branch name is
`doc-health/<short-description>` where `<short-description>` describes the
issue in 1-3 words. Upload to GitHub the branch to `origin`.

Not finding any issue is a good thing, do not create a branch for a trivial nit.

## Step 1: Check designs

Check the content of the `doc/design/` and `doc/developer-guide` folders. Read
[/docs/design/README.md](/docs/design/README.md) as it describes the expected
content.

Fix Mardown syntax, format, find broken links and report or fix them.

Verify that design documents match the implementation. Report non-trivial
discrepancies.

## Step 2: Check user guide

Check the content of the `doc/user-guide/` folder.

Fix Mardown syntax, format, find broken links and report or fix them.

Verify if the user guide content matches both the design and the
implementation. Fix when it does not.

## Step 3: Generate a report

Display a markdown table summarizing all the issues. The table must follow this
format:

| Summary | Branch |
|---|---|

The summary is short: 1 or 2 short sentences, 1-2 code links maximum.

The 'Branch' column contain a link to the branch on GitHub (if there is one).
