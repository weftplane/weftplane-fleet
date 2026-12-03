# Contributing to weftplane-fleet

Thank you for your interest in contributing. This repository is part of the
[Weftplane](https://github.com/weftplane/weftplane) platform.

## Commit messages

This project follows [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<optional scope>)!: <description>

[optional body]
```

Allowed types: `feat`, `fix`, `docs`, `chore`, `refactor`, `test`, `ci`,
`build`, `perf`, `revert`. Append `!` (or a `BREAKING CHANGE:` footer) for
breaking changes. CI enforces the subject format on every push.

## Developer Certificate of Origin (DCO)

All contributions must be signed off under the
[DCO](https://developercertificate.org/), certifying that you are entitled to
submit the contribution. Sign every commit with:

```sh
git commit -s
```

This adds a `Signed-off-by: Name <email>` trailer to the commit message.
PRs containing unsigned commits cannot be merged.

## Contract C7

`api/proto/controlstream/v1/controlstream.proto` is contract **C7** (Weft
Agent registration + control-stream protobuf), specified in
[docs/design-fleet.md](docs/design-fleet.md) §5. Both `weftplane-core` (hub) and the Weft
Agent implement against it. Changes are additive-only within
`wefteventversion` 1; breaking changes require a major version bump and
coordinated changes across the affected repositories — never edit
unilaterally.

## License

By contributing, you agree that your contributions are licensed under the
[Apache License 2.0](LICENSE).
