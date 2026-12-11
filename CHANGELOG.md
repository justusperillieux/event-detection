# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
While the major version is `0`, a minor release may break the API.

## [Unreleased]

## [0.1.1] - 2026-12-11

### Changed

- Requires `github.com/justusperillieux/concurrency` v0.4.0 and
  `github.com/justusperillieux/messaging` v0.2.1.

## [0.1.0] - 2026-12-11

First public release.

### Added

- `Observation[T]` (`NewObservation`) and `Event[T]` (`NewEvent`) with
  validated identities and times, UTC normalisation and copied attributes.
- `Detector[I, O]`, `DetectorFunc` and `Decision[O]`: detectors receive the
  observations and their versioned checkpoint and return one decision.
- `Engine[I, O]` (`NewEngine`): evaluates detectors in ID order with
  bounded parallelism, writes nothing if any evaluation fails, then commits
  every checkpoint through compare-and-swap and returns matched events in
  `(DetectorID, ID)` order, optionally deduplicated.
- `EventPublisher[T]`: validates a batch and publishes it in order as
  `messaging` envelopes on one subject.
- Package `window`: `Window[T]`, bounded by a time horizon and an item
  count and ordered by `(ObservedAt, ID)`.
- Package `rule`: `Predicate[T]` with `All` and `Any`, and `Sequence[T]`
  for ordered, gap-bounded correlation of named steps.
- Package `state`: the compare-and-swap `Store` port, the in-memory
  `MemoryStore`, and `Deduplicator`, which claims fingerprints for a TTL
  with a canonical 12-byte expiry and at most one concurrent winner.
- Sentinel errors for `errors.Is`, such as `ErrInvalidEngine`,
  `ErrInvalidEvent`, `state.ErrConflict` and `state.ErrCorruptState`.
- Requirements and architecture decision records under `docs/`.

Requires Go 1.25 or newer.

[Unreleased]: https://github.com/justusperillieux/event-detection/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/justusperillieux/event-detection/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/justusperillieux/event-detection/releases/tag/v0.1.0
