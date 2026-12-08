# Contributing

Thanks for helping. Bug reports and questions go in the
[issues](https://github.com/khopland/pgtasks/issues), and changes come as pull requests. For
anything bigger than a fix, open an issue first, so we can agree on the shape before you write it. Security
problems are reported privately: see [SECURITY.md](SECURITY.md).

## Building

You need Java 25 and Maven 3.9 or later; the build checks both. Nothing else: the Postgres tests
run on an embedded server (zonky) that the build downloads for Linux (x64 and Arm), macOS (Intel
and Apple silicon) and Windows (x64), so there is no Docker and no database to set up. The
dashboard is built with a Node that the build downloads into the local Maven repository the same
way.

```sh
mvn verify                                  # every module and every test, a few minutes
mvn verify -pl pgtasks-engine -am           # one module and what it depends on
mvn install -DskipTests                     # snapshots for examples/ to build against
```

The tests run on Postgres 17 unless you name another supported major, or a server of your own:

```sh
mvn verify -Dpgtasks.test.postgres.version=19
mvn verify -Dpgtasks.test.postgres.url=jdbc:postgresql://localhost:5432/postgres -Dpgtasks.test.postgres.user=postgres
```

Other runs, each also a CI job:

| What | Command |
|---|---|
| Thread interleavings of the engine's coordination code, on Fray's instrumented JDK | `mvn verify -pl pgtasks-engine -am -Pfray -Dtest='*FrayTest' -Dsurefire.failIfNoSpecifiedTests=false` |
| The TLA+ model of claims, fencing and completion, with TLC ([model/](model/README.md)) | `model/check.sh` |
| Coverage, one report for all modules in `pgtasks-coverage/target/site/jacoco-aggregate/` | `mvn verify -Pcoverage` |
| The release build without signing or uploading | see [RELEASING.md](RELEASING.md#checking-the-release-build-locally) |

The benchmarks in `pgtasks-benchmark` are never part of a normal build. Run one by name, with
the settings its Javadoc describes; [docs/benchmarks](docs/benchmarks) has earlier results:

```sh
mvn -Pbenchmark -pl pgtasks-benchmark -am test -Dtest=NotifyBenchmark -Dsurefire.failIfNoSpecifiedTests=false
```

### The dashboard

The dashboard is a React app in
[pgtasks-http/src/main/dashboard](pgtasks-http/src/main/dashboard), which the pgtasks-http build
bundles with Vite into its jar. To work on it, run `DashboardDemo` (in pgtasks-http's tests) for an
engine with topics, feeds and a workflow that keep busy, and Vite's dev server against it:

```sh
mvn install -DskipTests -pl pgtasks-http -am         # once
mvn test-compile exec:java -pl pgtasks-http -Dexec.mainClass=io.github.khopland.pgtasks.http.DashboardDemo -Dexec.classpathScope=test
cd pgtasks-http/src/main/dashboard && npm run dev   # in another terminal: http://localhost:5173/, reloads on save
```

`npm run build` checks the source (no HTML from strings, no `fetch` outside `src/api/client.ts`),
type-checks and bundles it, and `npm test` runs its unit tests; the Maven build runs both. The page
must run under the dashboard's Content-Security-Policy: no inline scripts or styles and no other
origins.

CI runs the build, Postgres 18 and 19, Fray, the model, coverage, the examples (built against the
snapshot) and the release check on every pull request.

### Finding flaky tests

A test that passes here and fails in CI now and then usually waits for the wrong thing: most often
for a handler to run rather than for its batch to commit. A CI runner has fewer CPUs and is
slower, so the race goes the other way there. `scripts/flaky-hunt.sh` runs tests over and over
the way such a runner does, so the race goes the other way here too:

```sh
scripts/flaky-hunt.sh pgtasks-spring-boot-starter TaskAutoConfigurationTest   # 20 runs, stops at the first failure
scripts/flaky-hunt.sh -n 50 -k pgtasks-engine 'CoalesceAndMergeTest#coalesce*' # 50 runs, counts the failures
scripts/flaky-hunt.sh -n 5 -s 1234567 pgtasks-spring-boot-starter TaskAutoConfigurationTest       # a failing seed again
```

Each run gives the test JVM two CPUs and turns on the engine's test jitter
(`-Dpgtasks.test.jitter=<seed>`, see `Jitter.java` in the engine). Jitter adds seeded random
pauses where the engine's threads race: before a claim, before a handler runs, after it returns,
before and after the completion commits, and before a wake-up is sent. Each seed turns on only some
of these points, so one thread is held back while the other goes ahead. A failing run prints its
seed and the command to run it again, on the same tests: the pauses are counted per JVM, so the
seed gives other pauses to one test run alone. The seed repeats the pauses, not the threads'
timing, so it may take a few runs to fail again. To use jitter in a plain Maven run:

```sh
mvn test -pl pgtasks-engine -Dtest=CoalesceAndMergeTest -DargLine='-Dpgtasks.test.jitter=random'
```

To fix such a test, wait for what the assertion reads. Wait for the stored state (`TaskTester.awaitIdle()`,
`admin().find(...)`, or the finished row in `task`), not for a list the handler fills.

## What a change needs

- **A test that fails without it.** Behaviour every store must share goes in the store TCK in
  `pgtasks-test` (`*Tck`), which the Postgres and in-memory stores both run, rather than in one
  store's tests.
- **Code that passes the compiler's checks.** Error Prone and NullAway run when the main code
  compiles and fail the build. Every package is `@NullMarked`; mark what may be null with
  JSpecify's `@Nullable`. Formatting follows [.editorconfig](.editorconfig): four spaces, and
  imports grouped as `java` and `javax`, then pgtasks, then the rest, then static imports.
- **A line in [CHANGELOG.md](CHANGELOG.md)** under `[Unreleased]` for anything a user would notice.
- **Docs.** If behaviour or configuration changes, update the README or the page in `docs/` that
  describes it.
- **The model**, if the change touches how tasks are claimed, completed, released, expired or
  revived: update [model/PgTasks.tla](model/PgTasks.tla) to match, and run `model/check.sh`.

Schema and API changes have rules of their own:

- **Schema.** A released versioned migration never changes; `SchemaFreezeTest` checks this.
  Change the schema with the next versioned file, and when a repeatable file changes, raise its
  `-- revision`. See [Changing the schema](docs/operations.md#changing-the-schema).
- **Public API.** After the first release, every build compares each jar with that release
  (japicmp). Before 1.0, a break is allowed when it is on purpose: list it as the build failure
  says and describe it in the changelog. See [API compatibility](RELEASING.md#api-compatibility).

## Pull requests

Keep a pull request to one topic, with `mvn verify` passing. Write commit messages with a short
subject in the imperative ("Call the dead-letter state dead_letter, not failed") and a body that says what changes
and why. Contributions are licensed under the [Apache License 2.0](LICENSE), like the rest of the
project.
