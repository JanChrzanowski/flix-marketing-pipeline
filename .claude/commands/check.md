---
description: Run ruff and tests, then fix every failure
---

Run `make check`. If anything fails, fix the root cause (no `noqa`, no skipped tests), then run `make check` again until it is green. Report what was fixed.
