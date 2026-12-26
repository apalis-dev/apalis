# Changelog

All notable changes to this project are documented in this file.

## [Unreleased]

- chore: add autofile to projects using apalis list ([#831](https://github.com/apalis-dev/apalis/pull/831))

## [1.5.0](https://github.com/apalis-dev/apalis/releases/tag/v1.5.0)

- fix(core)!: ensure poll stategies poll correctly. drops `on_poll` ([#843](https://github.com/apalis-dev/apalis/pull/843))
- fix(workflow): sequential tasks with malformed or unknown step indices now fail with a task error; tasks without a step index still start at the first step.

## [1.4.0](https://github.com/apalis-dev/apalis/releases/tag/v1.4.0)

- *deps(deps)*: bump metrics-exporter-prometheus from 0.18.3 to 0.19.0 ([#835](https://github.com/apalis-dev/apalis/pull/835))
- fix(workflow): a graph task whose metadata cannot be read now reports the real `GraphFlowContextError` instead of restarting as an entry task and failing with `DuplicateEntry` ([#830](https://github.com/apalis-dev/apalis/pull/830))

## [1.3.0](https://github.com/apalis-dev/apalis/releases/tag/v1.3.0)

- *ci(deps)*: bump sentry, uuid, rand and anyhow ([#828](https://github.com/apalis-dev/apalis/pull/828))
- fix(workflow): `GraphFlowContext` reports duplicate and malformed `is_initial` metadata instead of panicking or falling back to `true` ([#826](https://github.com/apalis-dev/apalis/issues/826))

## [1.2.0](https://github.com/apalis-dev/apalis/releases/tag/v1.2.0)

- *ci(deps)*: bump actions/checkout from 6.1.0 to 7.0.1 ([#815](https://github.com/apalis-dev/apalis/pull/815))
- chore: update clippy fixes for rust v1.100.x ([#816](https://github.com/apalis-dev/apalis/pull/816))

## [1.1.1](https://github.com/apalis-dev/apalis/releases/tag/v1.1.1)

- fix(cd): allow release descriptions to be handled correctly ([#812](https://github.com/apalis-dev/apalis/pull/812))
- fix(core): `Monitor::run_with_signal` reports worker and signal errors when a shutdown timeout is set ([#806](https://github.com/apalis-dev/apalis/pull/806))

## [1.1.0](https://github.com/apalis-dev/apalis/releases/tag/v1.1.0)

- *ci(deps)*: bump actions/checkout from 4 to 7 ([#753](https://github.com/apalis-dev/apalis/pull/753))
- fix(core): yield to the executor after a monitored worker restarts instead of re-polling it in a loop ([#805](https://github.com/apalis-dev/apalis/issues/805))
- fix(workflow)!: return errors for invalid graph tuple input counts ([#799](https://github.com/apalis-dev/apalis/issues/799)). For 2–12 element tuples, both `GraphCodec::encode` and `decode` now return `GraphFlowError`; codec errors must implement `Into<BoxDynError>` and remain available through the error source chain. Successful encodings are unchanged.
- fix(core): drain Shared sink buffers before flush and close ([#798](https://github.com/apalis-dev/apalis/pull/798))
- refactor(core): simplify tracing macros ([#796](https://github.com/apalis-dev/apalis/pull/796))

## [1.0.0](https://github.com/apalis-dev/apalis/releases/tag/v1.0.0)

- *bump*: to v1.0.0 ([#792](https://github.com/apalis-dev/apalis/pull/792))

### Upgrading to v1.0

Migrating from 0.7.x to 1.0.0 Start with the renames, then check the sections that match what you use.

#### Renames

| Before                    | After                   | PR     |
| ------------------------- | ----------------------- | ------ |
| `service_fn`              | `taskfn`                | [#586] |
| `WorkerContext::id()`     | `WorkerContext::name()` | [#586] |
| `Pipe::pipe_to_storage`   | `PipeExt::pipe_to`      | [#586] |
| `Parts<Ctx, Id>`          | `ExecutionContext`      | [#751] |
| `Task<Args, Ctx, IdType>` | `Task<Args>`            | [#751] |

#### Worker and Monitor

**`Backend` is now the second input to `WorkerBuilder`** ([#586], [#755])

`Backend` now uses Rust's default poll-based mechanism and is standardized (see also [#772]: `BackendConfig` and `WireFormatBackend`).

```rust
// Before
WorkerBuilder::new("tasty-banana")
    .backend(sqlite)
    .build(service_fn(task));

// After
WorkerBuilder::new("tasty-banana")
    .backend(sqlite)
    // default middleware: .layer / .data
    .build(task_fn);
```

**`Monitor` factories receive the worker run count** ([#586])

```rust
// Before
Monitor::new().register(WorkerBuilder::new("tasty-banana") /* ... */)

// After
Monitor::new().register(|runs: usize| WorkerBuilder::new("tasty-banana") /* ... */)
```

#### Tasks and metadata

- Metadata is now a key-value store ([#747]).
- Queue input removed from exposed endpoints ([#741]).

#### PR breakdown

- _bump_: to v1.0.0-rc.12 ([#791](https://github.com/apalis-dev/apalis/pull/791))
- _bump_: to v1.0.0-rc.11 ([#790](https://github.com/apalis-dev/apalis/pull/790))
- **fix(core)**: wake idle workers when monitor shutdown starts ([#777](https://github.com/apalis-dev/apalis/pull/777))
- _bump_: to v1.0.0-rc.10 ([#775](https://github.com/apalis-dev/apalis/pull/775))
- ci(deps): bump actions/cache from 4 to 6 ([#752](https://github.com/apalis-dev/apalis/pull/752))
- **chore (api)!**: standardize execution context ([#751](https://github.com/apalis-dev/apalis/pull/751))
- **chore**: bump opentelemetry_sdk ([#750](https://github.com/apalis-dev/apalis/pull/750))
- **refactor**: improve file storage adding csv functionality ([#749](https://github.com/apalis-dev/apalis/pull/749))
- **chore (api)!**: metadata as a key-value store ([#747](https://github.com/apalis-dev/apalis/pull/747))
- **chore**: improve `FromRequest` api adding `Option<T>` ([#746](https://github.com/apalis-dev/apalis/pull/746))
- **chore**: bump to v1.0.0 rc.9 ([#744](https://github.com/apalis-dev/apalis/pull/744))
- **feat (api)!**: remove queue input in expose endpoints ([#741](https://github.com/apalis-dev/apalis/pull/741))
- **feat**: idempotency for sql tasks ([#736](https://github.com/apalis-dev/apalis/pull/736))
- **chore**: bump to v1.0.0 rc.8 ([#734](https://github.com/apalis-dev/apalis/pull/734))
- **feat**: idempotency for tasks ([#726](https://github.com/apalis-dev/apalis/pull/726))
- **fix(tracing)**: improve OpenTelemetry context propagation across worker tracing layers ([#716](https://github.com/apalis-dev/apalis/pull/716))
- **deps(deps)**: bump sentry-\* from 0.46.2 to 0.47.0 ([#715](https://github.com/apalis-dev/apalis/pull/715))
- **chore**: bump to v1.0.0 rc.7 ([#714](https://github.com/apalis-dev/apalis/pull/714))
- **chore**: bump to v1.0.0 rc.6 ([#705](https://github.com/apalis-dev/apalis/pull/705))
- **fix (workflow)**: remove Display constraints in workflow service ([#704](https://github.com/apalis-dev/apalis/pull/704))
- **chore**: bump to v1.0.0 rc.5 ([#703](https://github.com/apalis-dev/apalis/pull/703))
- **chore (workflow)**: replace BoxDynError with concrete errors for better typing ([#695](https://github.com/apalis-dev/apalis/pull/695))
- **fix (workflow)**: handle multiple fanin collection scenarios ([#694](https://github.com/apalis-dev/apalis/pull/694))
- **chore**: bump to v1.0.0 rc.4 ([#685](https://github.com/apalis-dev/apalis/pull/685))
- **chore**: chore: expose TestWorker as stream ([#682](https://github.com/apalis-dev/apalis/pull/682))
- **fix**: impl serde for tracing context ([#680](https://github.com/apalis-dev/apalis/pull/680))
- **chore**: bump to v1.0.0 rc.3 ([#678](https://github.com/apalis-dev/apalis/pull/678))
- **feat**: introduce contextual tracing allowing passing previous span details ([#670](https://github.com/apalis-dev/apalis/pull/670))
- **feat**: handle long running tasks with a result collector ([#669](https://github.com/apalis-dev/apalis/pull/669))
- **chore**: add `DagCodec` trait which handles entry and output in dag nodes ([#668](https://github.com/apalis-dev/apalis/pull/668))
- **chore**: bump to v1.0.0 rc.2 ([#660](https://github.com/apalis-dev/apalis/pull/660))
- **refactor(apalis-sql)**: refactor `SqlDateTime` and `SqlDateTimeExt` to remove the `Sql` prefix ([#659](https://github.com/apalis-dev/apalis/pull/659))
- **chore**: chore: add file storage backend docs ([#658](https://github.com/apalis-dev/apalis/pull/658))
- **feat(apalis-sql)**: add `SqlDateTimeExt` trait for unified datetime handling with `time` crate support ([#655](https://github.com/apalis-dev/apalis/pull/655))
- **chore**: chore: prep codec and filestorage crates ([#653](https://github.com/apalis-dev/apalis/pull/653))
- **chore**: bump: introducing rc.1 ([#646](https://github.com/apalis-dev/apalis/pull/646))
- **chore**: feat: refactor and granulize traits ([#586](https://github.com/apalis-dev/apalis/pull/586))
- **refactor**: refactor: crates, workflow and BackendExt ([#623](https://github.com/apalis-dev/apalis/pull/623))
- **chore**: bump to v1.0.0 beta.1 ([#624](https://github.com/apalis-dev/apalis/pull/624))
- **chore(deps)**: update actions/checkout digest to 93cb6ef ([#628](https://github.com/apalis-dev/apalis/pull/628))
- **fix(deps)**: update rust crate sentry-core to 0.45.0 ([#633](https://github.com/apalis-dev/apalis/pull/633))
- **chore(deps)**: update actions/checkout action to v5 ([#634](https://github.com/apalis-dev/apalis/pull/634))
- **chore**: introduce `cargo audit` and `cargo vet` ([#640](https://github.com/apalis-dev/apalis/pull/640))
- **chore**: add cargo udeps ([#641](https://github.com/apalis-dev/apalis/pull/641))
- **fix**: TaskId<T> must be explicit to prevent defaulting to RandomId ([#643](https://github.com/apalis-dev/apalis/pull/643))
- **chore**: bump to v1.0.0 beta.2 ([#624](https://github.com/apalis-dev/apalis/pull/644))
- **fix(worker)**: fix pause/resume functionality ([#651](https://github.com/apalis-dev/apalis/pull/651))

### Breaking Changes

- **api**: standardize `Backend` by adding `BackendConfig` and `WireFormatBackend` ([#772](https://github.com/apalis-dev/apalis/pull/772))
- **api**: `Parts<Ctx, Id>` becomes `ExecutionContext<Connection, Id>` and merges Ctx into the task ([#751](https://github.com/apalis-dev/apalis/pull/751))
- **api**: Changed `Task<Args, Ctx, Idtype>` to `Task<Args, Connection, Id>` ([#751](https://github.com/apalis-dev/apalis/pull/751))
- **crates**: Moved backend crates to respective repos ([#586](https://github.com/apalis-dev/apalis/pull/586))
- **api**: `Backend` must be the second input in `WorkerBuilder` ([#586](https://github.com/apalis-dev/apalis/pull/586))
- **api**: `Backend` now uses rust default poll based mechanism and is standardized: ([#755](https://github.com/apalis-dev/apalis/pull/755))

```rust
let worker = WorkerBuilder::new("tasty-banana")
    .backend(sqlite)
    // default middleware
    // .layer
    // .data
    .build(task_fn);
```

- **api**: `Monitor` supports restarts and factory() becomes factory(usize) ([#586](https://github.com/apalis-dev/apalis/pull/586))

```rust
    Monitor::new()
        .register({
            WorkerBuilder::new("tasty-banana")
                ....
```

Becomes

```rust
Monitor::new()
        .register(|runs: usize| {
            WorkerBuilder::new("tasty-banana")
                ...
```

- **api**: `WorkerContext::id()` becomes `WorkerContext::name()` ([#586](https://github.com/apalis-dev/apalis/pull/586))
- **api**: `service_fn` becomes `taskfn` ([#586](https://github.com/apalis-dev/apalis/pull/586))
- **api**: `Pipe::pipe_to_storage` becomes `PipeExt::pipe_to` ([#586](https://github.com/apalis-dev/apalis/pull/586))

### Added

- **opentelemetry layer**: monitor tasks with [OpenTelemetry](https://docs.rs/opentelemetry/latest/opentelemetry/) metrics ([#663](https://github.com/apalis-dev/apalis/pull/663))
- **api**: `Monitor::should_restart` for controlling worker restarts ([#586](https://github.com/apalis-dev/apalis/pull/586))

```rs
Monitor::new()
    .register(|_| ...)
    .should_restart(|_ctx, last_err, _current_run| {
        // Don't restart on graceful exit
        matches!(last_err, WorkerError::GracefulExit)
    })
```

## [0.7.4](https://github.com/apalis-dev/apalis/releases/tag/v0.7.4)

### Fixed

- **MySQLStorage**: update MySQL query to correctly handle `last_seen` field ([#618](https://github.com/apalis-dev/apalis/pull/618))
- **fix**: buggy delay with stepped tasks ([#630](https://github.com/apalis-dev/apalis/pull/630))

## [0.7.3](https://github.com/apalis-dev/apalis/releases/tag/v0.7.3)

### Fixed

- **deps**: update rust crate redis to `0.32` ([#584](https://github.com/apalis-dev/apalis/pull/584))
- **deps**: update rust crate sentry-core to 0.42.0 ([#585](https://github.com/apalis-dev/apalis/pull/585))
- **deps**: update rust crate criterion to 0.7.0 ([#591](https://github.com/apalis-dev/apalis/pull/591))
- **deps**: update actions/checkout digest to 08eba0b ([#592](https://github.com/apalis-dev/apalis/pull/592))
- **deps**: update actions/checkout action to v5 ([#593](https://github.com/apalis-dev/apalis/pull/593))

## [0.7.2](https://github.com/apalis-dev/apalis/releases/tag/v0.7.2)

### Fixed

- **RedisStorage** the `stats` script is now compatible with dragonfly
- **examples** Prometheus example ([#562](https://github.com/apalis-dev/apalis/pull/562))
- **SqliteStorage** Event::Idle never trigger ([#571](https://github.com/apalis-dev/apalis/pull/571))
- **deps** : update rust crate redis to 0.31 ([#555](https://github.com/apalis-dev/apalis/pull/555))
- **deps** : update rust crate sentry-core to 0.38.0 ([#569](https://github.com/apalis-dev/apalis/pull/569))
- **deps** : update rust crate criterion to 0.6.0 ([#574](https://github.com/apalis-dev/apalis/pull/574))
- **error-handling** : ease the error type that is returned by a worker function ([#577](https://github.com/apalis-dev/apalis/pull/577))
- **PostgresStorage**: fix type error when updating jobs ([#539](https://github.com/apalis-dev/apalis/issues/539))
- **workflows** : improve permissions for github workflows ([#578](https://github.com/apalis-dev/apalis/issues/578))
- **deps** : update rust crate pprof to 0.15 ([#579](https://github.com/apalis-dev/apalis/issues/579))

## [0.7.1](https://github.com/apalis-dev/apalis/releases/tag/v0.7.1)

### Changed

- **SqliteStorage**: Consistent state fetch via returning update query and remove transactions ([#549](https://github.com/apalis-dev/apalis/pull/549))

### Fixed

- **PostgresStorage**: remove old, conflicting apalis.push_job database function ([#543](https://github.com/apalis-dev/apalis/pull/543))
- **deps**: update rust crate sentry-core to `0.37.0` ([#542](https://github.com/apalis-dev/apalis/pull/542))
- **apalis-sql**: Fix schedule job on sqlite and mysql + tests ([#556](https://github.com/apalis-dev/apalis/issues/556))
- **deps**: update rust crate metrics-exporter-prometheus to 0.17 ([#550](https://github.com/apalis-dev/apalis/issues/550))

### Tests

- **execute_next**: fix(tests): avoid execute_next timeout ([#548](https://github.com/apalis-dev/apalis/pull/548))

## [0.7.0](https://github.com/apalis-dev/apalis/releases/tag/v0.7.0)

### Added

- **api** add associated types to the Backend trait ([#516](https://github.com/apalis-dev/apalis/pull/516))
- **retry layer**: Integrate retry logic with task handling ([#512](https://github.com/apalis-dev/apalis/pull/512))
- **generic retry**: Persist check for tasks ([#498](https://github.com/apalis-dev/apalis/pull/498))
- **native TLS**: Add `async-std-comp-native-tls` and `tokio-comp-native-tls` features ([#525](https://github.com/apalis-dev/apalis/pull/525))
- **cron** : Introduce CronContext ([#488](https://github.com/apalis-dev/apalis/pull/488))
- **stepped tasks** : adds ability to execute stepped tasks ([#478](https://github.com/apalis-dev/apalis/pull/478))
- **SQL** : add support for job priority to SQL storages ([#533](https://github.com/apalis-dev/apalis/pull/533/))

### Fixed

- **PostgresStorage**: PostgresStorage get_jobs status conditional ([#524](https://github.com/apalis-dev/apalis/pull/524))
- **cron heartbeat**: Refactor and fix cron heartbeat ([#513](https://github.com/apalis-dev/apalis/pull/513))
- **RedisStorage**: Correct `running_count` statistic ([#506](https://github.com/apalis-dev/apalis/pull/506))
- **orphaned tasks**: Re-enqueue orphaned jobs before starting streaming ([#507](https://github.com/apalis-dev/apalis/pull/507))
- **deps**: Update Rust crate `redis` to `0.28` ([#495](https://github.com/apalis-dev/apalis/pull/495))
- **deps**: Update Rust crate `redis` to `0.29` and `deadpool-redis` to `0.20` ([#527](https://github.com/apalis-dev/apalis/pull/527))
- **features**: fix: ease apalis-core default features ([538](https://github.com/apalis-dev/apalis/pull/538))

### Tests

- **Integration tests**: Aborting jobs and panicking workers ([#508](https://github.com/apalis-dev/apalis/pull/508))
- **Worker tests**: Run a real worker in `testrunner` ([#509](https://github.com/apalis-dev/apalis/pull/509))

---

## [0.6.4](https://github.com/apalis-dev/apalis/releases/tag/v0.6.4)

### Changed

- **Version bump**: Increment to `v0.6.4` ([#500](https://github.com/apalis-dev/apalis/pull/500))

### Fixed

- **deps**: Update Rust crate `cron` to `0.15.0` ([#499](https://github.com/apalis-dev/apalis/pull/499))
- **deps**: Update Rust crate `sentry-core` to `0.36.0` ([#493](https://github.com/apalis-dev/apalis/pull/493))
- **vacuuming**: Handle vacuuming correctly for backends ([#491](https://github.com/apalis-dev/apalis/pull/491))

### Added

- **Redis keep_alive**: Prevent permanent failure after Redis restarts ([#492](https://github.com/apalis-dev/apalis/pull/492))

---

## [0.6.3](https://github.com/apalis-dev/apalis/releases/tag/v0.6.3)

### Changed

- **Version bump**: Increment to `v0.6.3` ([#490](https://github.com/apalis-dev/apalis/pull/490))

### Fixed

- **deps**: Update Rust crate `cron` to `0.14.0` ([#486](https://github.com/apalis-dev/apalis/pull/486))
- **deps**: Update Rust crate `sentry-core` to `0.35.0`
- **examples**: Several improvements and fixes ([#484](https://github.com/apalis-dev/apalis/pull/484), [#489](https://github.com/apalis-dev/apalis/pull/489))

---

## [0.6.2](https://github.com/apalis-dev/apalis/releases/tag/v0.6.2)

### Changed

- **Version bump**: Increment to `v0.6.2` ([#482](https://github.com/apalis-dev/apalis/pull/482))

### Fixed

- **Waker**: Handle only the latest waker ([#481](https://github.com/apalis-dev/apalis/pull/481))

---

## [0.6.1](https://github.com/apalis-dev/apalis/releases/tag/v0.6.1)

### Changed

- **Version bump**: Increment to `v0.6.1` ([#479](https://github.com/apalis-dev/apalis/pull/479))

### Fixed

- **Redis MQ**: Restore missing `message_id` ([#475](https://github.com/apalis-dev/apalis/pull/475))
- **Worker readiness**: Allow polling only when the worker is ready ([#472](https://github.com/apalis-dev/apalis/pull/472))

---

## [0.6.0](https://github.com/apalis-dev/apalis/releases/tag/v0.6.0)

### Changed

- **Version bump**: Introduce `v0.6.0` ([#459](https://github.com/apalis-dev/apalis/pull/459))
- **Branch name**: Rename `master` to `main` ([#456](https://github.com/apalis-dev/apalis/pull/456))
- **deps**: Various dependency updates (e.g., `tower` to `0.5`, `thiserror` to `v2`, etc.)

### Fixed

- **Redis**: Minor ACK bug ([#463](https://github.com/apalis-dev/apalis/pull/463))

---

## [0.5.5](https://github.com/apalis-dev/apalis/releases/tag/v0.5.5)

### Changed

- **Version bump**: `v0.5.5` ([#408](https://github.com/apalis-dev/apalis/pull/408))

### Fixed

- **tower**: Adjust for breaking changes ([#407](https://github.com/apalis-dev/apalis/pull/407))

---

## [0.5.4](https://github.com/apalis-dev/apalis/releases/tag/v0.5.4)

### Changed

- **Version bump**: `v0.5.4` ([#405](https://github.com/apalis-dev/apalis/pull/405))

### Fixed

- **deps**: Update Rust crate `tower` to `0.5` ([#396](https://github.com/apalis-dev/apalis/pull/396))
- **sqlx**: Update to `0.8.1` ([#403](https://github.com/apalis-dev/apalis/pull/403))

---

## [0.5.3](https://github.com/apalis-dev/apalis/releases/tag/v0.5.3)

### Changed

- **Version bump**: `v0.5.3` ([#328](https://github.com/apalis-dev/apalis/pull/328))
- **Repository metadata**: Add repository information ([#345](https://github.com/apalis-dev/apalis/pull/345))

### Fixed

- **Job context**: Ensure job context is tracked properly ([#289](https://github.com/apalis-dev/apalis/pull/289))

---

## [0.5.2](https://github.com/apalis-dev/apalis/releases/tag/v0.5.2)

### Changed

- **Version bump**: `v0.5.2` ([#322](https://github.com/apalis-dev/apalis/pull/322))

### Fixed

- **Timestamp**: Correct timestamp type for Postgres ([#321](https://github.com/apalis-dev/apalis/pull/321))
- **SQL config**: Allow SQL config values to be modified ([#320](https://github.com/apalis-dev/apalis/pull/320))

---

## [0.5.1](https://github.com/apalis-dev/apalis/releases/tag/v0.5.1)

### Changed

- **Version bump**: `v0.5.1` ([#265](https://github.com/apalis-dev/apalis/pull/265))

### Added

- **Shutdown terminator**: Graceful shutdown improvements ([#263](https://github.com/apalis-dev/apalis/pull/263))

### Fixed

- **deps**: Update Rust crate `redis` to `0.25`
- **deps**: Update Rust crate `cron` to `0.12.1`

---

## [0.5.0](https://github.com/apalis-dev/apalis/releases/tag/v0.5.0)

### Changed

- **Version bump**: `v0.5.0` ([#247](https://github.com/apalis-dev/apalis/pull/247))
- **Tokio**: Update to `1.36.0`

### Fixed

- **Examples**: Fix missing data in example ([#245](https://github.com/apalis-dev/apalis/pull/245))

---

## [0.4.9](https://github.com/apalis-dev/apalis/releases/tag/v0.4.9)

### Changed

- **Version bump**: `v0.4.9` ([#232](https://github.com/apalis-dev/apalis/pull/232))

### Fixed

- **deps**: Update Rust crate `futures-lite` to `2.2.0` ([#230](https://github.com/apalis-dev/apalis/pull/230))
- **MQ builder**: Various bug fixes and improvements ([#231](https://github.com/apalis-dev/apalis/pull/231))

---

## [0.4.8](https://github.com/apalis-dev/apalis/releases/tag/v0.4.8)

### Changed

- **Version bump**: `v0.4.8` ([#229](https://github.com/apalis-dev/apalis/pull/229))

### Added

- **Configurable concurrency** per worker ([#222](https://github.com/apalis-dev/apalis/pull/222))

### Fixed

- **deps**: Update Rust crate `smol` to `v2` ([#228](https://github.com/apalis-dev/apalis/pull/228))
- **deps**: Update Rust crate `async-trait` to `0.1.77` ([#225](https://github.com/apalis-dev/apalis/pull/225))

---

## [0.4.6](https://github.com/apalis-dev/apalis/releases/tag/v0.4.6)

### Changed

- **Version bump**: `v0.4.6` ([#197](https://github.com/apalis-dev/apalis/pull/197))

### Fixed

- **features**: Prevent forcing unintended dependencies by default ([#196](https://github.com/apalis-dev/apalis/pull/196))
- **worker spawn**: Use `executor.spawn` from within worker to start heartbeat tasks ([#195](https://github.com/apalis-dev/apalis/pull/195))

---

## [0.4.5](https://github.com/apalis-dev/apalis/releases/tag/v0.4.5)

### Changed

- **Version bump**: `v0.4.5` ([#181](https://github.com/apalis-dev/apalis/pull/181))

### Fixed

- **deps**: Update Rust crate `tokio` to `1.33.0` ([#180](https://github.com/apalis-dev/apalis/pull/180))
- **expose migrations**: Expose migrations for Postgres and SQLite ([#179](https://github.com/apalis-dev/apalis/pull/179))

---

## [0.4.4](https://github.com/apalis-dev/apalis/releases/tag/v0.4.4)

### Changed

- **Version bump**: `v0.4.4`
- **sqlx**: Update to `v0.7`
- **MySQL**: Fix typographical errors in queries

---

## [0.4.3](https://github.com/apalis-dev/apalis/releases/tag/v0.4.3)

### Changed

- **Version bump**: `v0.4.3`
- **deps**: Various updates (e.g., `tokio` to `1.29.1`, `pprof` to `0.12`, etc.)

---

## [0.4.2](https://github.com/apalis-dev/apalis/releases/tag/v0.4.2)

### Changed

- **Version bump**: `v0.4.2`
- **Publishing**: Fix missing `Cargo.toml` fields and workflows

### Fixed

- **Redis reconnection**: Resolve issues with Redis reconnect logic

---

## [0.4.1](https://github.com/apalis-dev/apalis/releases/tag/v0.4.1)

### Changed

- **Version bump**: `v0.4.1`

### Added

- Benchmarks for various storages (Postgres, MySQL, SQLite, Redis)

---

## [0.3.6](https://github.com/apalis-dev/apalis/releases/tag/v0.3.6)

### Changed

- **Version bump**: `v0.3.6`
- **Dependencies**: Various updates (e.g., `dashmap`, `env_logger`)

---

## [0.3.5](https://github.com/apalis-dev/apalis/releases/tag/v0.3.5)

### Changed

- **Version bump**: `v0.3.5`

### Fixed

- Removed `time` 0.1 from dependency tree
- Minor clippy fixes

---

## [0.3.4](https://github.com/apalis-dev/apalis/releases/tag/v0.3.4)

### Changed

- **Version bump**: `v0.3.4`
- **MySQL**: Implement heartbeat logic in `ReenqueueOrphaned` pulse

---

## [0.3.3](https://github.com/apalis-dev/apalis/releases/tag/v0.3.3)

### Changed

- **Version bump**: `v0.3.3`
- **Cron**: Introduce cron-based scheduling

---

## [0.3.1](https://github.com/apalis-dev/apalis/releases/tag/v0.3.1)

### Changed

- **Version bump**: `v0.3.1`
- **Docs & examples**: Various improvements

---

## [0.3.0](https://github.com/apalis-dev/apalis/releases/tag/v0.3.0)

### Changed

- **Major overhaul**: Removed Actix-based approach and introduced a tower-based job system
- **SQL**: Added Postgres, MySQL, SQLite support with `sqlx`
- **Redis**: Added Redis-based storage
- **Sentry**: Integrated Sentry for error tracking
- **Cron**: Basic cron scheduling support

---

> This **CHANGELOG** is a distilled view of the many commits shown in the log. If you need more granular details (e.g., every single merge or patch commit), you can expand each section to list additional commits or consult the full Git history.
