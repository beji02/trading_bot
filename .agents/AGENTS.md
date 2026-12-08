# Trading bot: instructions for coding agents

## Project
A personal project: HFT research on US stocks in a Rust simulator, RL agents trained in Python, and later live trading through retail broker APIs.

Paths are relative to the repo root.

- Plan and phases: `docs/ROADMAP.md`
- Reading list and data sources: `docs/REFERENCES.md`
- Broker and API research: `docs/BROKERS.md`
- Agent files: `.agents/`. This file lives at `.agents/AGENTS.md`, and the root `AGENTS.md` is a symlink to it. Skills are in `.agents/skills/`, and `.claude/skills` is a symlink to that folder.

## Rules (always follow)
- Keep answers short.
- When there's a decision to make, give 2–3 options and recommend one.
- Always write documentation in `docs/` for new code you implement, using the `documentation-writer` skill. Write it for humans: an experienced C++/Python developer who is new to Rust. Keep comments out of the code unless a line truly needs one; explanations go in the docs. Include Mermaid diagrams, made with the `mermaid-diagrams` skill, that show the structs and functions (class diagram), the call flow (sequence diagram) and any non-trivial logic (flowchart). Render them to check they work before finishing.
- Whenever you run an experiment (a spike, prototype, benchmark or comparison), document it and the decision it led to, using the `experiments` skill. Experiments must be replicable: keep the code in `experiments/NNN-name/` with pinned versions and a run script, and record the environment. Document how to test, run and benchmark it in `docs/experiments/NNN-name.md`, and add it to the index in `docs/experiments/README.md`.
- Secrets live only in `.env`, which is gitignored. Never commit them, print them, or copy them into other files. `.env.example` holds the variable names, with no values.
