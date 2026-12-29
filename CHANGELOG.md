# Changelog

All notable changes to Metronome are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). While the major version is 0, a minor version can contain breaking changes.

## [Unreleased]

### Changed

- Requires .NET 11 (was .NET 10), with the newest stable libraries; the package version is 0.2.0.
- Package version raised to 0.1.1 so the `Abderrelmsd.` package can be published to nuget.org; the code is unchanged.
- Now includes the work from the feature branches (`feature/test-fixture`); the package version is 0.1.1. Earlier history lives on those branches.
- NuGet package ID is now `Abderrelmsd.Metronome` (the `Abderrelmsd.` prefix avoids clashes on nuget.org). Namespaces and assembly names are unchanged. Packages come from nuget.org, so the GitHub Packages feed and its sign-in are gone from `nuget.config` and CI.

### Added

- GitHub Actions workflow that restores, builds, tests and packs on every push and pull request.
- `SECURITY.md` and this changelog.
- Package license (MIT) and tags in the NuGet package metadata.

### Removed

- Names of unreleased packages from the feed mapping in `nuget.config`.

## [0.1.0]

The version current when this repository was made public. Earlier history was not kept in this file.
