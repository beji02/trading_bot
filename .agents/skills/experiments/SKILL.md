---
name: experiments
description: Use whenever you create or run an experiment, spike, prototype, benchmark or technology comparison in this repo. It defines where the code goes, how to make it replicable, and how to document the results and the decision taken.
---

# Experiments: replicable, documented, with a decision

An experiment answers a question before we commit to a design: "does library X behave as we assume?", "which transport is fastest for our load?". Every experiment ends with a **documented decision**, even when the decision is "no change".

## Rules

1. **Number and name it:** `NNN-short-name`, with NNN continuing from the highest existing number in `docs/experiments/README.md`.
2. **Code goes in `experiments/NNN-short-name/`**, never only in a scratch or temp folder:
   - its own `Cargo.toml` (or `pyproject.toml`), with an empty `[workspace]` table so it builds on its own
   - **exact pinned versions** (`=x.y.z`), and the lock file committed
   - a **run script** (`run.sh`, or a `run` subcommand) that reproduces every result in the doc with one command
   - any tool it downloads goes into a gitignored folder inside the experiment, and the script fetches a **pinned version**
3. **Make it replicable:**
   - record the environment: OS and kernel, CPU (model and core count), RAM, Rust and tool versions, the date
   - fix every parameter that matters (rates, sizes, durations, seeds) in code or in the script's arguments, and print them with the results
   - if results vary between runs, run several times and say how much they vary
   - real data used as an input (for example message rates) must say where it came from
4. **Document it in `docs/experiments/NNN-short-name.md`** for a C++/Python developer who is new to Rust:
   - **Question:** what we wanted to know, and why it matters for the design
   - **Setup:** environment, versions, what the code does, with a diagram if it helps
   - **How to run:** build, test, run and benchmark commands, copy-pasteable, plus expected run time
   - **Method:** scenarios and parameters, and why they are realistic for this project
   - **Results:** tables with units, raw numbers kept next to the conclusions, and anything surprising
   - **Decision:** what was decided, why, and what would make us revisit it
   - **Status and date**
5. **Add a row to `docs/experiments/README.md`:** number, title, date, question, decision.
6. **Link back** from the design doc the experiment informed (for example `docs/architecture.md`), and record the decision there too.

## Doc template

```markdown
# NNN: Title

**Date:** YYYY-MM-DD · **Status:** done | in progress | superseded by NNN
**Decision:** one sentence.

## Question
## Setup
## How to run
## Method
## Results
## Decision
## Limits and open points
```
