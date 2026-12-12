# Agent Workflow Rules

When making changes to this repository, all AI coding agents MUST follow this Git and Pull Request workflow:

1. **Never commit or push directly to `main`.**
   - Always verify you are not on `main` before committing.
   - If you are on `main`, create a new branch from the latest `main` first.

2. **Use descriptive feature/fix branches.**
   - Name branches using a clear prefix:
     - `feat/<short-description>` for new features or enhancements
     - `fix/<short-description>` for bug fixes
     - `chore/<short-description>` for maintenance, docs, refactors, or tooling updates

3. **Open a Pull Request for human review.**
   - Push your branch to `origin` (`git push -u origin <branch-name>`).
   - Open a Pull Request against `main` using `gh pr create` with a clear summary and verification steps.

4. **Never merge Pull Requests automatically.**
   - Do NOT run `gh pr merge` or merge branches into `main` yourself.
   - Leave PR review and merging to the repository owner.
