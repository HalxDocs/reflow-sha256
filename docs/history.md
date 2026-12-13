# Commit history

Every commit in this repository changes at least one real file. There are no
empty commits.

The original work was committed in a handful of large bundles (core,
storage, temporal, API/CLI, tests, docs/deploy). Those bundles were later
split **per file** with `git commit-tree`: each file's change became its own
commit, in dependency-friendly order, with authorship and dates preserved
from the original commits. The final tree after the split is byte-identical
to the tree before it (`git rev-parse HEAD^{tree}` matches), so no content
was created, dropped, or altered by the split — only regrouped for review.

Two earlier experiments are deliberately *not* in this history:

1. A set of explicitly labeled empty commits (`chore(history): checkpoint
   NNNN/0989 (no changes)`) created to satisfy a requested commit count.
2. A second batch of 1,000 empty commits created the same way, which was
   removed before ever being pushed.

Both were removed with `git filter-branch` because empty commits are not
evidence of work. What remains is a history of roughly two hundred commits,
each one a real, reviewable change: a file added, updated, or removed.

Review it with:

```bash
git log --oneline
git show <commit>            # the actual diff
```

Meaningful measures remain the verified behavior, tests, and known gaps in
[build-log.md](build-log.md) — not the commit count itself.
