---
name: improve-code-health
description: >
  Checks the codebase for discrepancies with the coding guidelines. Goes through
  all guidelines and verify that they comply. For each problem is found,
  proposes a PR aiming at solving this specific problem.
---

# Improve code health

This repository contains coding guidelines and recommendations that it must
honor. The goal of this skill is to go through each, verify that the codebase
complies, and fix it when it does not.

This skill focuses on code health only: it checks coding guidelines, testing
best practices, logging conventions, outdates comments,... It does not verify
that the architecture of the codebase matches the design, and it does not look
for programming bugs.

## Step 1: Collect the code health items to verify

Guidelines specific to this repository are found under docs/developer-guide.
Turn those into an itemized list of code health items to verify. To this list,
add those general code health verification rules:

1. Look for outdated comments.
1. Look for redundant test cases.
1. Look at merging similar test cases into a test table.
1. Look for typos and grammatical errors.
1. Verify that the samples are correct: verify that the ScalingPolicy objects
   under the samples/ folder match the CRD (including the kubebuilder
   validations).
1. Verify cross-references, such as the validity of links in Markdown files.

## Step 2: For each item, verify if the codebase complies

Go through each item of the list and verify code compliance. Be thorough: for
example, since the coding style lean on
[Google Golang best practices](https://google.github.io/styleguide/go/best-practices),
go through all the best practices and verify all of them.

## Step 3: List the non-compliance to fix

Do not try to solve non-complicances that would requires a large refactoring.
Only report them with a short paragraph of explanation and relevant code links
(maximum 3).

If there are more than 10 non-compliances, chose the 10 most important ones. 

## Step 4: Fix the most important issues

For each issue that has been classified as important, write a commit resolving
it.

This skill aims at fixing punctual issues, not large code base refactoring: if
the commit is complex, do not submit it and mention it in the report (see next
step). A commit is complex if it's difficult to understand; note that it may be
large but not complex, for example because it is a collection of identical
changes made in different places.

For each problem, create a separate branch out of the `main` branch, and in each
add the required commits implementing the fix. Verify that the tests pass
run `make verify`) and fix them if needed. The branch name must follow the
`<skill>-<date>-<summary>` format, e.g.
`improve-code-health-2026-12-4-outdated-comment`.

## Step 5: Submit PRs

If the `gh` GitHub tool is installed, for each fix, submit a PR to GitHub. The
PR title must start with the `[Code Health]` tag, followed by a short, maximum
80 chars, imperative description without a full stop. For example:
`[Code Health] Remove redundant TestFoo test`.

The PR description should be a concisee, 1 to 2 paragraph summary of the problem
and its fix.

## Step 6: Generate a report

Display a markdown table summarizing all the non-compliances. The table must
follow this format:

| Title | Importance | Type | Summary | PR |
|---|---|---|---|---|

The 'importance' column allows to rank the problems criticity, from 'low' (e.g.
a typo) to 'high' (e.g. a vulnerability).

The 'type' column specifies if the problem is about: a bug, grammar, typo, Go
style, test,...

The summary is short: 1 or 2 short paraphraphs, 1-2 code links maximum.

The 'PR' column links to the GitHub PR if there is one. Also indicate the
corresponding branch name.
