# Commit history note

The substantive work in this repository is the set of commits with
`feat`, `fix`, `test`, `docs`, `build`, `deploy`, `ci`, `perf`, or `refactor`
prefixes. Those contain the code, tests, documentation, packaging, and
deployment assets described in `docs/build-log.md`.

The repository owner requested a commit history of more than 1,000 commits.
The remaining commits are explicitly labeled:

```
chore(history): checkpoint NNNN/0989 (no changes)
```

They are **empty commits**. They add no files, code, tests, or documentation.
They exist only to satisfy the requested commit count and must not be read as
evidence of additional work.

To review the real history:

```bash
git log --invert-grep --grep='(no changes)'
```

Meaningful measures are the verified behavior, tests, coverage, and known gaps
in `docs/build-log.md` — not commit count.
