# Working on Substrait Java

Read [readme.md](readme.md) for the project overview and
[CONTRIBUTING.md](CONTRIBUTING.md) for spec, style, build, and PR requirements.

## Code and tests

- Prefer simple code and descriptive names. Follow existing patterns and keep
  changes focused on the task. Avoid speculative abstractions and unrelated cleanup.
- Use comments to explain intent or non-obvious constraints. Keep implementation
  details close to the code and avoid duplicating them in documentation.
- Write focused tests whose names and assertions make the intended behavior clear.
  Cover meaningful edge cases and make failures easy to diagnose.
- For conversion changes, check both directions and add round-trip coverage.
  Assert the behavior under test directly when a round trip could hide a shared bug.
- Use focused checks while iterating, then run `./gradlew build` before pushing.
  Changes to shared code need validation across the affected modules and variants.

## Spec and compatibility

- This repository implements the Substrait spec. Check behavior against the spec
  version targeted by the current checkout.
- When the spec is unclear, check sibling implementations for consensus. Surface
  unresolved questions and assumptions in the PR instead of silently choosing semantics.
- Consider what the same application code will serialize before and after an
  upgrade. New encodings or function signatures can require downstream reader or
  execution support, especially when enabled by default.
- Explain new consumer requirements and consider opt-in behavior or a migration
  path. A spec-version bump and same-library round trips do not establish
  interoperability. Distinguish verified changes from unverified downstream support.

## Pull requests

- Keep changes easy to review. Separate independent behavior changes when practical.
- Keep titles and descriptions concise. Explain the rationale, compatibility
  impact, and spec version when relevant. Leave out file lists and CI status summaries.
- Follow the conventional-commit and breaking-change rules in CONTRIBUTING.md.
  The PR title and description become the squash-merge commit message.
- Keep issue and PR references in commit messages and PR descriptions. Source
  comments should describe behavior. Omit git attribution trailers from commit bodies.
