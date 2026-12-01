# Versions

Use the current documentation for the latest release or the previous release notes.

## Current Release

- [v26.11.3](/) - Current released documentation
- [v26.11.3 release notes](https://github.com/The-Pipeline-Framework/pipelineframework/releases/tag/v26.11.3)

## Previous Release

- [v26.11.2 release notes](https://github.com/The-Pipeline-Framework/pipelineframework/releases/tag/v26.11.2)

## About Versioning

Select an exact product BOM release. It records the tested framework, compiler, Connector, Block and
Expansion versions, which can differ. Maven build plugins need an explicit version from that release's
component table because a dependency BOM cannot manage build-plugin versions.
Do not infer compatibility guarantees from a version-number segment alone; use the release notes and
matching version snapshot for the contract shipped by that release.

```mermaid
flowchart LR
    R[Released artefacts] --> N[Release notes]
    R --> S[Frozen docs snapshot]
    M[Current main documentation] --> F[Next released snapshot]
```

## Documentation Snapshot Policy

This site points the current release documentation to the root. Before tagging a release, update the
current version and release-notes entries to the new release, and set the previous release entry to the
release being replaced. When the release receives a frozen documentation
snapshot, create it with:

```bash
cd docs
npm run snapshot -- --version vX.Y[.Z]
```
