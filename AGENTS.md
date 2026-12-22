# Repository instructions for Codex

This repository is My learning-oriented C++ message broker project. The goal is a clean, explainable, benchmarked single-node implementation for SDE interviews, not a production Kafka clone.

## Required reading

Before modifying code, read these documents and inspect the actual repository:
- [Requirements and scope](docs/requirements.md)
- [Design decisions](docs/design_decision.md)
- [Architecture and responsibilities](docs/architecture.md)
- [Message lifecycle](docs/message_lifecycle.md)
- [Wire and storage contracts](docs/protocol.md)
- [Repository layout](docs/file_structure.md)
- [Implementation roadmap](docs/implementation.md)
- [Working agreement](docs/codex.md)

The requirements are the scope contract; the roadmap is an intended sequence, not evidence of completed work. The implementation status must reflect the code and tests that actually exist. If documents conflict or a significant design decision is needed, explain the issue and ask before changing scope.

## Working rules

- Develop one small, testable increment at a time. Do not implement the entire roadmap at once.
- Explain the goal, affected files, relevant concepts, and trade-offs in plain language before making a substantial change.
- Keep implementation readable and modular. Prefer simple, correct C++20, RAII, standard containers, mutexes and condition variables over premature optimizations.
- Target Linux; use a Docker-based development environment on macOS. Use Linux epoll when implementing the Reactor.
- Preserve the explicitly agreed multiple-producer and multiple-consumer model, including separate consumer group offsets and partition-level parallelism.
- Add or update tests for every increment. Use `assert` for test checks and keep side effects outside assertions. Run relevant tests and report actual results. Never claim performance or durability that has not been measured or tested.
- Keep documentation current. Mark only verified milestones complete.
- After each verified increment, inspect the diff and suggest a focused commit message using the format `type : description`. Leave staging and commits to the owner. Do not push without permission.
- Do not add replication, consensus, checksums, dead-letter queues, custom lock-free queues or exactly-once transactions unless the owner explicitly changes the scope.
- Do not manufacture implementation progress. If the repository contains only documentation, begin with roadmap Phase 1 when asked.
