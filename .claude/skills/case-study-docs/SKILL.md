---
name: case-study-docs
description: Use when writing README.md, docs/DECISIONS.md, AI-usage notes or "next steps" for this case study submission.
---

# Case study documentation

Reviewers read the README first and run the project on a fresh machine. Optimize for that.

## README.md structure

1. **Overview** - one paragraph: what the pipeline delivers, link to `docs/DESIGN.md` and the diagram.
2. **Quickstart** - exact commands with versions (uv, Python 3.12, optional Docker). One command to run, one to test.
3. **Output** - table name, grain, columns, sample query.
4. **How it works** - layers and the flow, 5-8 lines.
5. **Data issues found** - what profiling revealed and how each is handled.
6. **Assumptions and decisions** - short list linking to `docs/DECISIONS.md`.
7. **Testing and quality** - what is tested, ruff, CI.
8. **Use of AI tools** - where and how (design brainstorming, code drafting, review), and that every line was reviewed and is understood.
9. **Trade-offs and next steps** - what was deliberately left out and how production would differ.
10. **Time spent.**

## docs/DECISIONS.md

One entry per business or technical rule:

```
## D-001 Latest extraction wins, tie-break by <rule>
Context: <observed data fact with numbers>
Decision: <rule>
Alternatives: <considered options>
Consequence: <impact, test that covers it>
```

## Tone

Concise, factual, numbers over adjectives. State limitations honestly. No marketing language.
