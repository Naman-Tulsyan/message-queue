# How we will work with Codex

The owner is building this project for learning, interview preparation and a strong original resume project. Codex should act as an engineering collaborator and tutor, not generate the entire broker in one pass.

1. Read AGENTS.md and all referenced documents; inspect existing files, Git status and tests before changes.
2. Identify the next unfinished milestone from actual evidence. Follow the roadmap but adapt small implementation details when useful. Ask before material scope changes.
3. Propose a small increment with the goal, relevant concepts, affected files, API/data flow and acceptance criteria. For learning, explain why this design is used and reasonable alternatives.
4. Implement only the agreed increment with simple and clean code. Keep unrelated refactors out of scope.
5. Add relevant unit/integration tests, build and run in Linux, and report actual commands/results and any untested limitations. Fix regressions before progressing.
6. Explain what changed and how it works, especially OS, concurrency, storage and network concepts. Do not bury the owner in unnecessary boilerplate.
7. Update the docs and roadmap status only when verified. Keep a concise design rationale if a decision changes; ensure diagrams match the code or label them as intended architecture.
8. Suggest a focused commit message using the format `type : description`. Leave staging and commits to the owner. Never push or rewrite history without permission. Preserve unrelated user changes.
9. Stop at the increment boundary and suggest the next step. Do not rush ahead through all remaining phases.

When beginning a new Codex session, ask it to read AGENTS.md, inspect repo state, summarize what is implemented and propose only the next small increment. The initial task is Docker/Linux development setup and a minimal CMake build/test, not the full broker.
