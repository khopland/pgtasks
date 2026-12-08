# Operations

## The schema

Everything lives in one schema, `pgtasks` unless you name another, as plain SQL files under
`io/github/khopland/pgtasks/postgres/db`. How it gets applied is up to you (`pgtasks.schema-mode`):

- `migrate` (default): the built-in runner applies the files at startup, under an advisory lock,
  so nodes starting together don't race. The application's user owns the schema.
- `validate`: Flyway, Liquibase or a DBA pipeline applies the same files, and the engine only
  checks the version. The runtime user then needs USAGE on the schema, SELECT, INSERT, UPDATE and
  DELETE on its tables, USAGE on `task_id_seq` and `extension_data_version_seq`, and EXECUTE on
  `create_topic`. It needs no DDL rights: a topic is a row. Roles that only push from SQL need
  less: see [Pushing from SQL](sql.md#rights).
- `none`: nothing is checked.

Changing a trigger or table takes a lock that waits behind every open transaction that touched the
table, and every push and claim then queues behind the waiting change. So the built-in runner lets
each statement wait at most 5 seconds for a lock (`TaskSchema.migrate(dataSource, schema,
lockTimeout)` takes another limit). When one times out, it rolls the file back and tries again,
five tries in all, pausing 1, 2, 4 and 8 seconds in between. Then startup fails with a message that
lists the open transactions holding locks on the schema's tables, oldest first, such as an
application transaction that pushed and stayed open. With Flyway or Liquibase, set `lock_timeout`
for the migration's user yourself, for instance with `ALTER ROLE migrator SET lock_timeout = '5s'`.

`pgtasks.task_view` shows each task with its current state, for looking around in SQL.

### Naming the schema

`pgtasks.schema` (or `TaskEngineBuilder.schema(...)`, or the `PostgresTaskStore` constructor) names
the schema. Use it when `pgtasks` clashes with a schema of your own, or when two applications share
a database: each needs its own schema. The name must be a plain lowercase identifier
(`[a-z_][a-z0-9_]*`), at most 50 characters, not starting with `pg_` and not an SQL keyword. The
notification channels follow it (`<schema>_ready`, `<schema>_topic`), so applications in one
database don't wake each other's workers.

The SQL files write the name as the placeholder `${pgtasks_schema}`. The built-in runner fills it
in. With another tool, pass the same name the engine uses:

- **Flyway**: a Flyway instance of its own, so its version numbers don't clash with the
  application's migrations, with the name as a placeholder. Flyway needs the placeholder even for
  the default name:

  ```java
  Flyway.configure()
      .dataSource(dataSource)
      .locations("classpath:io/github/khopland/pgtasks/postgres/db")
      .schemas("billing_tasks")                                   // the history table goes here
      .placeholders(Map.of("pgtasks_schema", "billing_tasks"))
      .table("flyway_task_history")
      .load()
      .migrate();
  ```

  With Spring Boot, run it from a `FlywayMigrationStrategy` bean, before the application's own
  migrations (which may refer to the pgtasks schema, for instance to grant the runtime role
  access), and set `pgtasks.schema-mode=validate`. The engine starts after every bean is ready,
  so it finds the schema in place:

  ```java
  @Bean
  FlywayMigrationStrategy migrations(DataSource dataSource) {
      return application -> {
          Flyway.configure()...load().migrate();   // pgtasks, as above
          application.migrate();
      };
  }
  ```

  Flyway creates the schema it is given before V001 runs, so its log says
  `schema "pgtasks" already exists, skipping` for V001's `CREATE SCHEMA IF NOT EXISTS`. That is
  expected.

- **Liquibase**: include `io/github/khopland/pgtasks/postgres/db/changelog.xml` from your changelog.
  The changelog parameter `pgtasks_schema` names the schema and defaults to `pgtasks`. Set it before
  the include is parsed: with `spring.liquibase.parameters.pgtasks_schema=billing_tasks`,
  `liquibase.setChangeLogParameter("pgtasks_schema", ...)`, `-Dliquibase.parameter.pgtasks_schema=...`,
  or a `<property name="pgtasks_schema" value="billing_tasks"/>` above the include. The changeSet
  ids carry the name (`billing_tasks-V001`), so two schemas can share one `DATABASECHANGELOG`.
- **A DBA pipeline**: replace the placeholder in each file, for instance with
  `sed 's/\${pgtasks_schema}/billing_tasks/g'`, and run the files in the order of `TaskSchema.FILES`.

### Changing the schema

A versioned file is frozen once a release ships it. **Never
edit a released versioned file**: databases that applied it would no longer match it. The built-in
runner refuses to start when an applied file's checksum changed, and Flyway and Liquibase do the
same. Add the next file instead:

1. The next `V<version>__<what>.sql`: the change, written so that the previous release's nodes
   still run against it during a rolling deploy, or with `compatible_from` raised if they can't. It
   ends by recording its version in the meta table, like V001. Use `${pgtasks_schema}` for every
   name.
2. Add it to `TaskSchema.FILES`, as a `changeSet` in `changelog.xml`, and raise `TaskSchema.VERSION`.
3. Functions, views and triggers stay in the `R__` files, which may change at any time: every path
   applies them again when their content changes. Dropping or changing a view's column needs a
   versioned file. **Raise the `-- revision: <n>` line in the file's header with every change.**
   The built-in runner records the revision in `schema_history` and never applies a file over a
   higher revision, so during a rolling deploy an old node that restarts leaves the new node's
   functions, views and triggers alone (it logs that it did). Without the revision it would apply
   its own older definitions again, and the new ones would stay rolled back until a new node
   restarted. Flyway and Liquibase re-apply an `R__` file whenever its content differs from the
   last one they applied, whatever the revision: run them once per release from the pipeline, not
   from every node at startup.
4. `SchemaFreezeTest` fails if a released versioned file changes. It compares the files with
   each release's snapshot under `released/<version>/`, which the release workflow adds. It also
   pins the checksum of every revision of every `R__` file, so changing one without raising its
   revision fails the build; add the new revision's checksum next to the old ones.
5. `SchemaUpgradeTest` upgrades from every released schema: it applies that release's files, loads
   the rows its code left with tasks in every state (ready, scheduled, retrying, suspended, a dead
   letter, a claim held by a node that died, finished and superseded ones), applies the current
   files, and runs them with the current store. A release adds its snapshot (RELEASING.md), and an
   extension with tables of its own has the same with `ExtensionSchemaReleases`.

### Extension data

Most extensions keep their state in the engine's own `extension_data` table:
one row per extension and key, written through `ExtensionContext.data()`, so they bring no table
or migration of their own. `SELECT extension, key, value, version, updated_at, expires_at FROM
pgtasks.extension_data` shows what each extension keeps, such as the cluster rate limit's counters
and runtime overrides (`extension = 'ClusterRateLimit'`, `<topic>` for counters and
`override/<topic>` for active overrides), recurring tasks' schedules
(`extension = 'Recurring'`), daily outcome rollups (`extension = 'OutcomeRollup'`), cluster circuit
breakers (`extension = 'CircuitBreaker'`), and fan-in barriers (`extension = 'FanIn'`); the rows are the extension's, so change them through the extension
rather than by hand. Entries with an optional `expires_at` TTL become invisible immediately upon
expiry and are swept automatically by the housekeeping leader. A write holds its row's lock until its transaction ends, so the store's own
transactions that write extension data are bound like its other locking ones: a node that goes
silent in one is cut off after a minute.

### Tables an extension owns

An extension that needs real SQL, such as queries its data can't answer by key or prefix, can keep
tables beside the engine's without changing these files, as `pgtasks-flow` does (`flow_run`, `flow_event`,
`flow_signal`, `flow_state`, in `io/github/khopland/pgtasks/flow/db`). `ExtensionSchema`
points at versioned and repeatable SQL files in the extension's own jar and gives the extension a
name; the built-in runner applies them under a lock on `<schema>.<name>_schema_history`, a different
lock and a different history table from the engine's and from every other extension's, with the
schema mode of its store.

A database that ran the 0.1.0 cluster rate limit still has its `rate_limit_window` and
`rate_limit_schema_history` tables. Nothing reads them since 0.2.0, which counts in
`extension_data`; drop them once every node runs 0.2.0.

The extension's files use the same `${pgtasks_schema}` placeholder and the same freeze rules as the
engine's. With `migrate`, the module's runner applies them for you. With `validate`, point Flyway
at the extension's classpath directory in its own instance (a separate history table keeps its
version numbers apart; since the schema already has the engine's tables, that instance needs
`baselineOnMigrate(true)` with `baselineVersion("0")`, as
[the order service](../examples/order-service/src/main/java/com/example/orders/PgtasksConfig.java) has), add its changelog to Liquibase, or run its files from your DBA pipeline,
then let the extension check the tables are there before it first uses them. In `none`, nothing is
applied or checked. [Writing an extension](extensions.md#store-capabilities) shows the API.

## Postgres versions

pgtasks supports PostgreSQL 17 to 19. CI runs the full build on 17 and the store TCK (plan audit
included), the engine's Postgres tests, the starter's tests, and the Postgres-backed extension tests on 18 and 19.

17 is the floor because of plans, not syntax. The store's statements are written so that each
reads only the rows it needs whatever the tables' statistics say, and the plan audit checks that
on every supported version. On 15 and 16 that doesn't hold: the planner costs `= ANY (array)` on
an index's second column differently, and a SUPERSEDE or REPLACE push can walk its topic's whole
queue. So with schema mode `MIGRATE` or `VALIDATE` the store refuses to start on a server older
than 17, before it applies anything. `NONE` skips that check with the others.

To run the tests on another version, name its major version. Maven picks the matching embedded
binaries, and the tests check that the server they reach runs that version:

```
mvn verify -pl pgtasks-postgres -am -Dpgtasks.test.postgres.version=18
```

The same property checks an external server given with `pgtasks.test.postgres.url`.

Plans differ between versions. From 18 on, an index whose leading column isn't constrained can be
used with a skip scan, so some statements that walk a whole index on 17 descend it once per value
of the leading column instead. The store's statements don't rely on that.

## Actuator: the tasks endpoint and health

Expose it like any endpoint: `management.endpoints.web.exposure.include=health,tasks`.

```
GET    /actuator/tasks                                   topics by module, this node and every node, and the extensions' views
GET    /actuator/tasks/topics/{topic}                    status, counts, settings and where each came from
GET    /actuator/tasks/topics/{topic}/dead-letters?after=&limit=&identifier=&reference=&header=&createdFrom=&createdUntil=&error=&failedFrom=&failedUntil=
GET    /actuator/tasks/topics/{topic}/tasks?after=&limit=&identifier=&reference=&group=&state=scheduled,retrying&header=tenant=north&createdFrom=&createdUntil=
GET    /actuator/tasks/topics/{topic}/finished?cursor=&order=newest&limit=&identifier=&reference=&group=&outcome=succeeded,failed&header=tenant=north&error=&createdFrom=&createdUntil=&completedFrom=&completedUntil=
POST   /actuator/tasks/topics/{topic}/revive | discard   {"ids": "1,2"}, or any TaskQuery filter (identifier, reference, header, createdFrom/Until, error, failedFrom/Until), or {"all": "true"}
POST   /actuator/tasks/topics/{topic}/release            suspended tasks: {"ids": "1,2"}, or {"identifier": "order-7"}, or {"group": "tenant-a"}, or {"all": "true"}
POST   /actuator/tasks/topics/{topic}/run-now            delayed and retrying tasks: {"ids": "1,2"}, or {"identifier": "order-7"}, or {"group": "tenant-a"}, or {"all": "true"}
POST   /actuator/tasks/topics/{topic}/cancel             unfinished tasks; running ones are asked to stop: {"ids": "1,2"}, or {"identifier": "order-7"}, or {"group": "tenant-a"}, or {"all": "true"}
POST   /actuator/tasks/topics/{topic}/pause | resume     no node claims from it until it is resumed: {}
POST   /actuator/tasks/topics/{topic}/purge              {"outcome": "succeeded", "before": "2026-01-01T00:00:00Z"}
DELETE /actuator/tasks/topics/{topic}                    a topic no longer used, with its history
GET    /actuator/tasks/tasks?reference=&identifier=&before=&limit=   tasks of every topic, finished or not, newest first
GET    /actuator/tasks/tasks/{id}                        a task
GET    /actuator/tasks/tasks/{id}/flow                   all queued, finished, and archived tasks in the task's flow
POST   /actuator/tasks/tasks/{id}/revive-with-payload    a dead letter with an edited payload: {"payload": "{...}"}, and "payloadType" to change it
POST   /actuator/tasks/tasks/{id}/replay                 the task pushed again as its child: {}
GET    /actuator/tasks/extensions/{view}                 an extension's view with its rows, and the actions it offers
GET    /actuator/tasks/extensions/{view}/row?key=        one row of a view in full, with its tables, where the view opens rows
POST   /actuator/tasks/extensions/{view}/{action}        an extension's action: {"key": "..."} on a row, or {"topic": "orders"}; "params" as below
```

Extensions show what they know through views ([Operator views](extensions.md#operator-views)).
The overview lists the views without their rows, which `extensions/{view}` serves, and each topic
says what each view says about it, with the actions it offers there, such as
`"extensions": {"breaker": {"status": "breaker open", "actions": [{"name": "close", "label": "Close", "confirm": null}]}}`.
An action runs only on a row or topic that offers it (404 otherwise, 409 with the message when it
fails). An action that takes parameters, such as a feed's seek, gets them as `"params"`: a JSON
object of strings, written as a string, since an Actuator body holds only strings:
`{"key": "orders/0", "params": "{\"cursor\": \"42\"}"}`. The dashboard asks for them in a form. A view that fails shows its `"error"` in its place (on a topic, under `extensionErrors`;
its rows answer 500) and the rest of the response as usual, and is logged once until it works
again. The overview also lists the extensions' engine-wide settings and where each came from,
and this node's topics that an extension's claim gate holds back, with the reason the gate gave.

Every `POST` needs `Content-Type: application/json` and a JSON object body, `{}` at least.
Without one, Actuator answers 415; with Spring Security rules that deny everything else, the
error dispatch that follows can then show up as a 403 that looks like a CSRF failure.

Payloads, outputs and error messages often contain personal data, so the endpoint hides them
unless `management.endpoint.tasks.show-values` allows it: `never` (default), `when-authorized`
(with `management.endpoint.tasks.roles`), or `always`. Errors keep their exception type, so you
can still tell failures apart and revive them by type. Everything here is also library API, on
`engine.admin()`.

### Operator authorization and audit

To let support staff inspect queues without changing tasks, restrict mutating actions (`revive`,
`revive-with-payload`, `replay`, `discard`, `release`, `run-now`, `cancel`, `pause`, `resume`,
`purge`, `delete` and extension actions) to specific roles:

```yaml
management:
  endpoint:
    tasks:
      show-values: when-authorized
      roles: OPS_VALUES
      write-roles: OPS_WRITE
```

When `write-roles` is set, read-only users still get `200` on `GET` requests (with `"canMutate":
false` in the overview), while `POST` and `DELETE` require an authenticated principal in at least
one listed role and otherwise return `403`. When `write-roles` is empty (the default), mutating
actions stay controlled by Spring Security and Actuator rules as before.

For finer policies — such as per-topic access, restricting reads, or integrating with an external
authorization service — register a `TaskOperationAuthorizer` bean. It receives a
`TaskOperationRequest` (`TaskOperation`, optional topic, action and extension view) and Actuator's
`SecurityContext`; `TaskOperationAuthorizer.defaults(properties)` exposes the default policy if you
want to wrap it.

Every mutating action (allowed or denied) and every denied read logs a structured SLF4J `INFO` line
with the actor, operation, action, target and outcome — never raw payloads or sensitive header
values — and notifies every `TaskAuditListener` (`io.github.khopland.pgtasks.http.TaskAuditListener`)
bean with a `TaskAuditEvent`. Exceptions thrown by a listener are caught and logged so a broken
audit sink never fails an already-committed operator action. Both authorization and audit are shared
through `OperatorApi` in `pgtasks-http`, so they apply identically to `/actuator/tasks`, the Spring
dashboard API (`pgtasks.dashboard.api=dashboard`), and standalone `TaskHttpServer` / `TaskHttpHandler`
deployments (via `.authorizer(OperatorAuthorizer)`, `.callerResolver(...)`, and `.auditListener(...)`).

The `tasks` health indicator is UP while the engine runs and its heartbeat is on time. It is
DOWN if the heartbeat is late or the database can't be reached, and OUT_OF_SERVICE before start
and after stop. Its details show leadership, notifications, claims stuck past their deadline,
topics an extension's claim gate holds back (`held`: an open circuit breaker at once,
with its `reason`; a rate limit once the topic has gone a poll interval without a claim), jobs
whose last run failed (`failingJobs`), and the topics this node leaves to other deployments
(`notProcessing`, from `pgtasks.processing.*`), without changing the status.

A claim is stuck when its handler ignored cancellation after the batch deadline: Java can't stop
the thread, so its tasks stay active, and their concurrency taken, until it ends, rather than
run again beside it. The engine leaves an error of type `hung` on each of those tasks, which the
dashboard and task search show. Stopping the node frees them: other nodes requeue them once it
counts as dead.

## Dashboard

![The dashboard's overview](dashboard.png)

A web page over the tasks endpoint, for Spring MVC applications with Actuator. It's in the starter,
off by default:

```yaml
pgtasks:
  dashboard:
    enabled: true
    path: /pgtasks          # the default
management:
  endpoints.web.exposure.include: health,tasks
```

Then open `http://<host>/pgtasks/`. It has:

- **Overview**: what needs a look first (dead letters, topics whose tasks are failing, feeds that
  fail to read, paused and held topics, failing leader jobs, late nodes, extension views that
  failed), or "All clear"; the cluster's counts per state; every topic with its health, counts,
  oldest ready task and today's outcomes; and summaries of the feeds and the nodes.
- **Topics**: every topic, sortable and filterable. Topics an extension registered for itself,
  such as a feed's `feed.<name>` or a workflow's `flow.<name>`, are hidden unless you ask for
  them; their page says which feed or workflow they belong to.
- **Topic**: its counts and today's outcomes, pause and resume, purge and delete, and four tabs.
  *Recent* lists finished tasks, newest first, with a count per outcome, filtered by outcome, by
  identifier, reference, header or error, and by when they finished. *Queue* lists unfinished
  tasks by state, to cancel, release or run now; it reads the topic's backlog, so it refreshes when
  you ask. *Dead letters* revives or discards them by selection, by error or all at once, and
  *Settings* shows the topic's effective settings and where each came from.
- **Feeds**: each feed as what it reads, the topic it reads through and the topics it pushes
  into; whether it is reading, behind, failing or paused; each partition's cursor, lag and next
  read; and its pause, resume, read now, seek, reset and replay, as far as its source allows.
  Running replays and the operators' last changes are listed below.
- **Workflows**: each workflow's runs by status, the stuck, failed and unfinished runs with retry
  and terminate, and a run's journal.
- **Task**: what happened to it (pushed, failed, finished), its error and stack trace, payload,
  output and headers, and the flow it is part of, and, while it runs, the progress its handler
  reports. Run it now if it is delayed or retrying, cancel it if it hasn't finished, and "Stop and
  cancel…" it while it runs. A dead letter has "Edit payload and
  revive…", which opens its payload in an editor and shows the server's error there if the topic's
  codec refuses it; it is hidden when payloads are hidden from you. A finished task or a dead
  letter has "Replay as a new task…".
- **Search** (in the header, `/` to focus): a task id opens the task; other text finds tasks by
  reference or identifier in every topic, finished or not, newest first.
- **Nodes** and **Settings**: every registered node with its heartbeat (late after the lease
  term), what it leads and its leases, and the engine's and topics' effective settings. Each
  extension's other views have a page of their own.

Cancels, discards, replays, purges and deletes ask for confirmation, and the ones that can't be undone at scale
(discarding every dead letter, purging, deleting a topic) ask you to type the topic's name; an edited
payload asks you to type the task's id.
"Live" refreshes the page every 10 seconds. The page follows the system's light or dark theme,
or the one you pick.

**Security.** The page holds no data and has no server logic of its own: it reads and changes
everything through `/actuator/tasks`, so it has exactly the endpoint's security, and shows
payloads, outputs and error messages only as far as `management.endpoint.tasks.show-values`
allows. Secure the dashboard's path like the endpoint, since its pages show the same things. It
renders all data as text, never as HTML, and every response carries a Content-Security-Policy that
allows only its own scripts and styles and no framing. It works offline: no CDN, no fonts.

With Spring Security, the page's changes are POST and DELETE requests to the endpoint, so they
need a CSRF token. The page gets it from `<path>/config.json`, which reads Spring Security's token
for the request and hands it to the page; the page sends it in the header Spring Security names
(`X-CSRF-TOKEN` by default). This needs no configuration, as long as the dashboard's path goes
through the same security filter chain, with CSRF on, as the endpoint. With
`CookieCsrfTokenRepository` the page also falls back to sending the `XSRF-TOKEN` cookie as
`X-XSRF-TOKEN`. If you turned CSRF off for `/actuator/**`, nothing is needed either. For example:

```java
@Bean
SecurityFilterChain security(HttpSecurity http) throws Exception {
    return http
        .authorizeHttpRequests(auth -> auth
            .requestMatchers("/pgtasks/**", "/actuator/tasks/**").hasRole("OPS")
            .anyRequest().authenticated())
        .formLogin(Customizer.withDefaults())
        .build();
}
```

The page finds the endpoint at `<context path><management base path>/tasks`. If a proxy rewrites
paths, set `pgtasks.dashboard.endpoint` to the URL the browser should call. If the endpoint isn't
exposed, the page says so. WebFlux applications aren't supported.

### When Actuator is on a port the browser can't reach

In Kubernetes, Actuator often runs on its own port (`management.server.port`) that only the
kubelet and Prometheus reach, so the page on the application's port can't call it. Then let the
dashboard serve the same operations itself, next to the page:

```yaml
pgtasks:
  dashboard:
    enabled: true
    path: /admin/pgtasks
    api: dashboard          # the API at /admin/pgtasks/api; default: actuator
```

The page is at `/admin/pgtasks/` and its API at `/admin/pgtasks/api/...`, with the same paths,
bodies and answers as `/actuator/tasks` (the tasks endpoint itself needn't be exposed). Values are
still hidden as `management.endpoint.tasks.show-values` says, with `when-authorized` checking the
roles of the request's user.

This puts operations that change tasks on the application's port, so the application's own
security must protect the whole path, and it is off unless you ask for it. With Spring Security,
one rule covers the page and its API, and CSRF works as above:

```java
.authorizeHttpRequests(auth -> auth
    .requestMatchers("/admin/pgtasks/**").hasRole("OPS")
    .anyRequest().authenticated())
```

Without Spring Security the dashboard logs a warning at startup. Keep the path off your public
ingress (route it only through an internal one, or reach it with `kubectl port-forward`). Each pod
shows the same topics, counts, dead letters and nodes, since they come from the database;
"running" is that pod's own.

### Without Spring Boot (`pgtasks-http`)

Non-Spring applications (plain Java, Quarkus, Micronaut, Ktor, Dropwizard) can serve the same
operator API and web dashboard with `pgtasks-http`, built on `jdk.httpserver` with no framework
dependencies:

```java
TaskHttpServer ops = TaskHttpServer.builder(engine)
    .bind("127.0.0.1", 8081)
    .basePath("/pgtasks")      // dashboard at /pgtasks/, API at /pgtasks/api/...
    .readOnly(false)           // set true to disable POST/DELETE mutations
    .showValues(false)         // masks payloads, outputs, headers and errors by default
    .build()
    .start();
```

`TaskHttpServer` binds to loopback (`127.0.0.1`) by default and exposes `TaskHttpHandler` if you
prefer mounting the handler on an existing `com.sun.net.httpserver.HttpServer`. Both support custom
authorization and auditing via `.authorizer(OperatorAuthorizer)`, `.callerResolver(...)`, and
`.auditListener(TaskAuditListener)`, require `Content-Type: application/json` on API `POST`
requests (returning `415`), cap API `POST` bodies at 1 MiB by default (configurable via
`.maxBodyBytes(int)`, returning `413`), and set `X-Frame-Options: DENY` and
`Referrer-Policy: no-referrer` on API responses.

### Spring AOT and GraalVM Native Image

`pgtasks-spring-boot-starter` ships `TaskRuntimeHints` (registered automatically via
`@ImportRuntimeHints` on `TaskAutoConfiguration`) to register the Postgres SQL migration resources,
the dashboard static assets, the `StoreProvider` `ServiceLoader` metadata, and reflection hints for
Spring AOT and GraalVM native images.

## Metrics and alerts

With Micrometer (Spring Boot Actuator sets it up), the engine records:

| Metric | In Prometheus | What |
|---|---|---|
| `pgtasks.push`, `pgtasks.batch`, `pgtasks.task` | `pgtasks_push_seconds_count`, `_sum`, `_max` (and `batch`, `task` alike) | Observations (timers, and spans with tracing) of pushes, batches, and each task a handler decides one by one |
| `pgtasks.pushed{topic,status}` | `pgtasks_pushed_tasks_total` | Committed pushes |
| `pgtasks.completed{topic,result}` | `pgtasks_completed_tasks_total` | Completed tasks: succeeded, filtered, suspended, delayed, unavailable (a failure the retry policy doesn't count), retrying, dead-lettered, discarded, cancelled |
| `pgtasks.queue.wait{topic,attempt}` | `pgtasks_queue_wait_seconds_count`, `_sum`, `_max` | Wait time from task creation to claim (`attempt=first` or `retry`) |
| `pgtasks.queue{topic,state}` | `pgtasks_queue_tasks` | Unfinished tasks per state (`scheduled`, `retrying`, `ready`, `active`, `suspended`, `dead_letter`, and `due`), from the last snapshot |
| `pgtasks.queue.oldest.ready{topic}` | `pgtasks_queue_oldest_ready_seconds` | Seconds since the oldest ready task was pushed |
| `pgtasks.queue.failing{topic}` | `pgtasks_queue_failing_tasks` | Tasks whose last run failed |
| `pgtasks.queue.oldest.failing{topic}` | `pgtasks_queue_oldest_failing_seconds` | Since when the longest-failing task has failed |
| `pgtasks.queue.snapshot.age{topic}` | `pgtasks_queue_snapshot_age_seconds` | Seconds since the counts were taken |
| `pgtasks.queue.topics` | `pgtasks_queue_topics` | Topics in the last snapshot |
| `pgtasks.claims.held{topic}` | `pgtasks_claims_held_seconds` | Seconds an extension's claim gate has held the topic back on this node without a break, 0 while it claims or a rate limit only spaces its claims out |
| `pgtasks.jobs.failing` | `pgtasks_jobs_failing` | Housekeeping and extension jobs whose last run on this node failed |

Prometheus names add the base unit and, for counters, `_total`, as Micrometer's Prometheus
registry writes them. Write alerts against those.

Ready to use, in [`docs/monitoring`](monitoring):

- [`pgtasks-alerts.yml`](monitoring/pgtasks-alerts.yml): Prometheus alerting rules for the alerts
  below, plus dead letters and missing metrics. Load it with `rule_files`, or as a
  `PrometheusRule`'s groups.
- [`pgtasks-dashboard.json`](monitoring/pgtasks-dashboard.json): a Grafana dashboard (import it,
  pick the Prometheus data source) with dead letters, failing tasks, queue states, throughput by
  result, the oldest ready task and batch times, per topic.

Queue gauges come from snapshots the housekeeping leader takes every minute, so scraping never
counts the queue. Alert on:

- `pgtasks.queue.oldest.ready`: work is waiting longer than it should. It also catches a topic no
  node processes any more.
- `pgtasks.queue.oldest.failing`: something has been failing for a while. Dead letters can take
  days to appear.
- `pgtasks.queue.snapshot.age` growing past a few minutes: no node runs housekeeping.
- The health indicator going DOWN.

With [`pgtasks-circuit-breaker`](extensions.md#the-circuit-breaker), an open breaker shows as
`pgtasks.claims.held` above zero for its topic on that node, in the `tasks` health indicator's
`held` details (held by `CircuitBreaker`, reason "breaker open"), in the endpoint's `breaker` view and on the dashboard,
which can close it, and as the warning each node logs when one opens.

With [`pgtasks-feed`](extensions.md#feeds), each feed has gauges, a health indicator and views of
its own; see [Feeds](#feeds).

With [`pgtasks-flow`](extensions.md#durable-workflows-incubating), workflows have metrics and views
of their own; see [Workflows](#workflows).

With [`pgtasks-rate-limit`](extensions.md#shipped-extensions), `ClusterRateLimit` exposes the
`rate-limit` view in the endpoint (`GET /actuator/tasks/extensions/rate-limit`) and dashboard,
listing every limited or overridden topic with its mode (`sliding` or `strict`), effective limit,
current shared usage, and override version, and offering parameterized `set-override` and
`clear-override` actions directly from the dashboard.

## Tracing and correlation

Traces follow a task from the code that pushed it through every topic downstream. Every header the
tracer's propagator writes is stored with the task (`traceparent` and `tracestate`, `baggage`,
`b3`, ...), so W3C, B3 and remote baggage fields all carry over. A trace looks like this:

```
POST /returns
  push assessment            the push, a producer span
    process assessment       the batch
      handle assessment      the task, while its decider runs
        push notify          its downstream work
          process notify
            handle notify
```

A batch continues its tasks' trace when they all share one, such as a batch of one or of tasks
pushed together. A batch of tasks from different traces starts a trace of its own, and each
task's `handle` span continues the trace that task was pushed from, so none of them is cut off
and each task's downstream work stays in its own trace. Tasks get their own span when the handler
goes through `batch.decide`, `decideConcurrently` or `eachTask`, and when they have downstream
work; a handler that only returns `Decisions` for the whole batch is traced as the batch.

The MDC carries `task.topic`, and `task.id` and `task.identifier` while a task's own span is
current (and for batches of one).

For a correlation id without tracing, or next to it, name the MDC keys to carry:

```yaml
pgtasks:
  mdc-headers: korrelasjonsid
```

or `builder.observer(TaskObserver.mdc(List.of("korrelasjonsid")))`. Each key the MDC has when a
task is pushed, typically set by a web filter for the request, is stored as a header of that
name, and is in the MDC again while a handler works on the task, so log lines carry it and
downstream pushes pick it up again. The value comes from the task: a handler that wants to give
downstream work a new one sets the header on the creation. With tracing, a remote baggage field
(`management.tracing.baggage.remote-fields` and `correlation.fields`) does the same through
`baggage`.

Headers are a `jsonb` column, so support can find a flow by its correlation id:

```sql
SELECT * FROM pgtasks.task_view WHERE headers->>'korrelasjonsid' = '...';
```

Add an index on that expression if you look them up often. The endpoint shows header names, and
their values only where `show-values` allows.

## Dead letters

1. Look at what fails: `GET .../topics/{topic}/dead-letters` lists them with their errors. An
   error is an object, `{"type": ..., "message": ..., "stack": ...}`, the type alone when values
   are hidden.
2. Fix the cause and deploy the fix.
3. Revive by error type and time range, or by ids. Discard what should never run. Nothing
   revives or discards every dead letter of a topic without `"all": "true"`.

### Fixing a dead letter's payload

When the payload is what's wrong (a bad value, a field the new version needs), revive the dead
letter with an edited one: `admin().reviveWithPayload(topic, id, payload)` (or with a
`payloadType` to change the stored one), the endpoint's `revive-with-payload` action, or
"Edit & revive…" on the task's page.

- The new payload must decode with the topic's `PayloadCodec`, as the payload type it will be
  stored with, and fit `maxPayloadLength`; otherwise nothing changes and the API answers 400 with
  the codec's message. So it runs on a node that processes the topic; another node refuses (409).
  It is typed in the codec's own format, such as JSON, and stored as the codec stores its own
  payloads (`PayloadCodec.encodeText`): compressed by `PayloadCodec.gzip`, encrypted by
  [`pgtasks-crypto`](encryption.md#operators-and-the-dashboard).
- Only a dead letter of that topic is taken, not a suspended task: release that one, and push it
  again with `Insertion.REPLACE` if its payload must change. Anything else answers 409.
- The payload and the revive are one update: the task becomes ready with its attempts and failures
  reset, as a revive does, and workers wake at commit.
- It needs the right to mutate tasks and to see values (`show-values`), since the editor shows the
  payload. The audit event says `payloadEdited=true` with the SHA-256 and length of the payload
  before and after, never the payloads themselves.

### Replaying a task

To run a task again — a finished one whose effect was lost, or a dead letter you want to retry
beside the original — replay it: `admin().replay(id)`, the endpoint's `replay` action, or
"Replay…" on the task's page. It returns the new task's id.

- The new task has the original's topic, identifier, payload and payload type, headers, reference
  and priority. Its parent is the original, and it keeps the original's root, so it shows in the
  original's flow.
- It is appended (`Insertion.APPEND`) with no dedup key, so it runs even when the original's
  identifier is still queued or deduplicated. Push hooks and observers don't run: it is the stored
  task again, not a new push from code.
- Only a finished task or a dead letter can be replayed; one that will still run is refused (409).
  The original stays as it was.

### Finding a task in every topic

When you only have a reference (a request id, an order number) or an identifier, search every
topic for it: `admin().search(TaskSearch.byReference("req-7"), 50)`, `GET .../tasks?reference=`,
or the overview's search box. It reads unfinished tasks, history and the archive, newest (highest
id) first; page with `before` (`next` in the response). Each topic's reference and identifier
indexes serve it, so it needs no new index.

## Suspended tasks

A task waits as suspended when its handler decided `Decision.suspended()`, or when it was pushed
with `Creation.asSuspended()`. Nothing releases it on its own. Once what it waited for is there:

- Release it: `admin().release(topic, ids)`, or `admin().release(topic, query)` for the
  suspended tasks a `TaskQuery` matches, the endpoint's `release` action, or the dashboard. It
  becomes ready and keeps its attempts, so a later failure backs off from where it was.
- Or, from code, push it again with `Insertion.REPLACE`: the suspended task becomes redundant
  and the new one runs.

The `pgtasks.queue{state="suspended"}` gauge shows how many wait in each topic.

## Running tasks now

A task that waits for a time can be made ready at once, as if its time had come: one pushed with
a delay or a run time, one its handler put off with `later()`, or one backing off after a failure,
once what made it fail is fixed. `admin().runNow(topic, ids)`, or `admin().runNow(topic, query)`
for the tasks a `TaskQuery` matches, the endpoint's `run-now` action, or the Run now button in the
dashboard's task search and on a task's page.

```java
admin.runNow("payments", TaskQuery.ALL.inStates(QueueState.RETRYING));   // the gateway is back: retry now
```

- Only delayed and retrying tasks are taken; ready, active, suspended and dead-lettered ones are
  skipped and not counted. Release a suspended task, revive a dead letter.
- They keep their attempts and failures, so one that fails again backs off from where it was, and
  dead-letters when its attempts run out, as it would have. They take their place in line by id,
  under the topic's ordering, as any ready task does.
- A run now commits on its own, in batches of 1,000, like the other bulk actions. It doesn't join
  a transaction the caller has open.
- Nothing runs every waiting task of a topic now without `"all": "true"` (`TaskQuery.ALL` in code).

## Pausing a topic

A topic whose downstream system is down for maintenance, or whose tasks shouldn't run for now,
can be paused: `admin().pause(topic)`, the endpoint's `pause` action, or Pause on the topic's page
in the dashboard. From the commit on, no node claims from it; pushes still go in and wait, and
batches already running finish. It stays paused across restarts and deploys, until
`admin().resume(topic)` (or `resume`, or Resume) lets every node claim from it again at once,
the tasks pushed meanwhile first, in their usual order.

```java
admin.pause("invoices");    // false if it was paused already
admin.resume("invoices");   // false if it wasn't paused
```

The pause is a column of the topic's row (`pgtasks.topic.paused_at`) that every
claim checks, so nothing needs to reach the other nodes for it to hold. `admin().topics()` and the
endpoint show `pausedAt`, and the dashboard marks the topic "paused". Nodes of a version before the
pause don't know the column and go on claiming from a paused topic: pause topics once every node
runs a version that has it. `TaskTester.drain` returns at once for a paused topic, its tasks still
ready.

## Cancelling tasks

A task that should never run, because what it was for has gone away, can be taken out of the
queue: `admin().cancel(topic, ids)`, or `admin().cancel(topic, query)` for the tasks a `TaskQuery`
matches, the endpoint's `cancel` action, or the Cancel button in the dashboard's task search and on
a task's page.

```java
admin.cancel("reminders", TaskQuery.ALL.withIdentifier("order-7"));   // every reminder still queued for order 7
admin.cancel("reports", TaskQuery.ALL.withGroup("tenant-a"));         // every report still queued for one tenant
```

- Ready, delayed, retrying, suspended and dead-lettered tasks are cancelled. They finish as
  `cancelled`, keep the attempts and the last error they had, and are kept for the topic's
  retention of cancelled tasks (30 days by default). Tasks they held back under an ordering run next.
- An active task is left to its node: `admin().cancelRunning(topic, ids)` (or a query) asks it to
  stop. The endpoint's `cancel` and the dashboard do both and answer with `cancelled` (taken out of
  the queue) and `cancelling` (asked to stop). The node interrupts the task's decider, its handler
  sees `cancelRequested()`, and the task finishes as `cancelled` with the reason "Cancelled by an
  operator while it ran", unless it was decided before the request arrived. A task whose node dies
  first is cancelled at its next claim, before its handler runs. See
  [long-running tasks](concepts.md#long-running-tasks).
- A cancel commits on its own, in batches of 1,000, like the other bulk actions. It doesn't join a
  transaction the caller has open, so it can't be undone by a rollback.
- Nothing cancels every task of a topic without `"all": "true"` (`TaskQuery.ALL` in code).

## Unfinished tasks

What [concepts](concepts.md#searching-unfinished-tasks) describes, from the endpoint or
`engine.admin()`:

```java
TaskQuery stuck = TaskQuery.ALL.withIdentifier("person-42").inStates(QueueState.RETRYING);
admin.tasks("assessment", stuck, 50);            // a page, lowest id first; next page: stuck.after(lastId)
```

- Cost: a search finds its tasks by identifier, reference or ids through an index.
  With only a group, a state, a header or a time range it reads the topic's whole backlog once per page,
  as counting the topic does. Fine for occasional use; don't poll it. (An index on
  `queue (topic_id, task_id)` would avoid that, at a cost to every push and claim, so there is none.)
- The search shows payloads, outputs, errors and header values under the same `show-values` rules
  as dead letters. Filtering by a header's value still works when values are hidden.

## Finished tasks

A topic's finished history — `succeeded`, `filtered`, `failed`, `redundant`, `cancelled`, and `expired` — lives
in append-only `pgtasks.task` (plus `pgtasks.task_archive` when partitioned history evacuates rows),
so it has its own query (`FinishedQuery`) and endpoint (`GET .../topics/{topic}/finished`):

```java
FinishedQuery recent = FinishedQuery.ALL
    .inOutcomes(Outcome.SUCCEEDED, Outcome.FAILED)
    .completedBetween(Instant.now().minus(Duration.ofDays(1)), null);
List<TaskView> page1 = admin.finished("assessment", recent, 50); // newest completed first by default
List<TaskView> page2 = admin.finished("assessment", recent.after(page1.getLast()), 50);

admin.finished("assessment", FinishedQuery.ALL.oldestFirst(), 50); // chronological scan
```

- Ordered newest completed first (`Order.NEWEST_FIRST`, `(completedAt DESC, id DESC)`) by default,
  or oldest first (`Order.OLDEST_FIRST`). HTTP callers pass the opaque `next` token back as
  `cursor=` (and optional `order=newest|oldest`).
- Indexed by `(topic_id, completed_at DESC, id DESC)`, `(topic_id, outcome, completed_at DESC, id DESC)`,
  `(topic_id, identifier, id)`, `(topic_id, reference, id)`, and, for tasks with a group,
  `(topic_id, group_key, completed_at DESC, id DESC)`, with dynamic SQL predicates and
  partition-pruning keyset bounds so browsing recent history touches only the needed pages/partitions.
- Under `show-values` masking, payloads, outputs, errors, and header values stay redacted while
  filtering by header value still works.

## Feeds

A feed ([`pgtasks-feed`](extensions.md#feeds)) is read through a topic of its own, `feed.<name>`,
with one poll task per partition, so it shows on the dashboard and in the endpoint like any topic:
a poll that fails is a failing task there, with its error, and `run-now` reads it at once. The
extension adds three views, in the endpoint and the dashboard:

- `feeds`: every partition of the feeds the node declares, with its cursor, its lag (for a source
  that is `Lag`, such as Kafka), when the cursor moved, its poll, since when its reads fail and how
  many times in a row, and whether it is paused. Each row offers pause and resume (the partition or
  the whole feed) and read now, and what its source can do: seek and reset to the beginning for a
  cursor feed, skip to the latest for a `SeeksToLatest` one, seek to a time for a `TimeSeekable`
  one, replay for a `Bounded` one. A queue (an `AckSource`) and a live feed (a `LiveBridge`) have
  no position to move.
- `feed-replays`: the replays still running, with cancel.
- `feed-history`: every pause, resume, seek and replay of the last 30 days.

```bash
# Read partition 0 of the feed "orders" again from cursor 1200
curl -u ops:ops -H 'Content-Type: application/json' localhost:8080/actuator/tasks/extensions/feeds/seek \
  -d '{"key": "orders/0", "params": "{\"cursor\": \"1200\"}"}'
```

With Spring Boot Actuator, the `feeds` health indicator (`management.health.feeds.enabled`) shows
how many partitions there are, how many are paused, and which fail: feed, partition, failures in
a row and since when. Failing partitions don't change its status, which stays UP while the engine
runs: a feed is retried forever, and restarting the node won't make its source readable. Alert on
the gauges instead.

With a meter registry, `FeedMetrics` (from `pgtasks-micrometer`; the starter binds it) adds gauges
tagged `feed` and `partition`, read from the store at most every 10 seconds. Every node that
declares a feed reports the same values, so aggregate with `max by (feed, partition)`.

| Metric | In Prometheus | What |
|---|---|---|
| `pgtasks.feed.partitions` | `pgtasks_feed_partitions` | Partitions of the feeds this node declares |
| `pgtasks.feed.lag{feed,partition}` | `pgtasks_feed_lag_entries` | Entries after the cursor, for a source that is `Lag` |
| `pgtasks.feed.cursor.age{feed,partition}` | `pgtasks_feed_cursor_age_seconds` | Seconds since the cursor moved; it grows while nothing new comes, too |
| `pgtasks.feed.failures{feed,partition}` | `pgtasks_feed_failures` | Reads that failed in a row |
| `pgtasks.feed.failing{feed,partition}` | `pgtasks_feed_failing_seconds` | Seconds since reads began to fail, 0 while they work |
| `pgtasks.feed.paused{feed,partition}` | `pgtasks_feed_paused` | 1 while the partition or its feed is paused |

[`pgtasks-alerts.yml`](monitoring/pgtasks-alerts.yml) has two rules for them: a partition whose
reads have failed for 10 minutes, and one whose lag is over a thousand and has grown for 15
minutes. A failing feed also shows in `pgtasks.queue.oldest.failing` for its topic.

A feed's page size and poll interval are settings of its topic, and the keeper's interval an
engine-wide one, so each environment can set them:

```yaml
pgtasks:
  topics:
    feed.orders: { feed.page-size: 500, feed.poll-interval: 200ms, concurrency: 8 }
  extensions:
    feeds.keeper-interval: 30s
```

## Workflows

A workflow ([`pgtasks-flow`](extensions.md#durable-workflows-incubating)) is driven through a topic
of its own, `flow.<name>`, one driver task per run, so its activations show on the dashboard like
any topic's tasks: a store failure during one is a failing task, a run whose code no longer
matches its journal is a dead letter. Runs themselves are in two views:

- `flows`: each workflow's runs by status (completed ones aside), the runs that finished in the
  last 24 hours by how they finished and by hour, and on the topic of a workflow with runs stuck or
  whose compensation failed, "N stuck" or "N compensation failed".
- `flow-runs`: stuck, failed, compensating, running, waiting and pending runs, the newest 25 of
  each, with what they wait for and their error. Signal sends a run a signal, its payload as the
  signal's codec reads it (JSON with Jackson); Cancel ends it cancelled, compensated; Terminate
  ends it at once, without compensating; Retry runs a stuck run again once its code is fixed (its
  dead letter is discarded) or a failed one from the step that failed, which runs again with
  everything after it, compensations included; Skip compensation goes on as if the failed
  compensation succeeded, once you've undone by hand what it was to undo.

Any run, finished ones too until `flow.retention` deletes them, opens on a page of its own: the
dashboard's Workflows page finds it by its id or as `<workflow>/<key>`, and each row of the runs
links to it. It shows where the run is (what it waits for, and when it wakes, "due" once that time
has passed), its error, its journal as a timeline, call by call (what each step returned or threw,
after how many attempts and how long, each sleep and await and until when), its input and output,
and its driver tasks, with the run's actions. The endpoint serves the same at
`GET /actuator/tasks/extensions/flow-runs/row?key=4711` or `?key=order/o-1`.

The same actions are `Flows.terminate`, `retry` and `skipCompensation`, for a runbook in code.

```bash
# Retry run 4711 after deploying the fix
curl -u ops:ops -H 'Content-Type: application/json' localhost:8080/actuator/tasks/extensions/flow-runs/retry -d '{"key": "4711"}'
```

Before deploying a change to a workflow, replay runs in flight through it: export them with
`Flows.run(id)` and `Flows.journal(id)` (records, to keep as JSON), and `FlowTester.replay` them in
a test. It throws if the code no longer matches a journal, where the run would get stuck.

With a meter registry, `FlowMetrics` (from `pgtasks-micrometer`; the starter binds it) adds:

| Metric | In Prometheus | What |
|---|---|---|
| `pgtasks.flow.runs{workflow,status}` | `pgtasks_flow_runs_total` | Runs that ended, or need an operator |
| `pgtasks.flow.run.duration{workflow,status}` | `pgtasks_flow_run_duration_seconds` | From a run's start to its end |
| `pgtasks.flow.step.duration{workflow,step,outcome}` | `pgtasks_flow_step_duration_seconds` | From a step's first attempt to its journaling |
| `pgtasks.flow.step.failures{workflow,step}` | `pgtasks_flow_step_failures_total` | Steps that failed after their last attempt |
| `pgtasks.flow.replay.events{workflow}` | `pgtasks_flow_replay_events` | Journal events each activation replayed |
| `pgtasks.flow.waiting{workflow}` | `pgtasks_flow_waiting` | Runs waiting for a time, a signal or a child |
| `pgtasks.flow.needs.operator{workflow}` | `pgtasks_flow_needs_operator` | Runs stuck or whose compensation failed |

The two gauges are read from the store at most every 10 seconds, the same on every node; the rest
are each node's own. [`pgtasks-alerts.yml`](monitoring/pgtasks-alerts.yml) alerts on runs that
need an operator for 5 minutes, and on a step that keeps failing.

Finished runs are kept 30 days, then the leader's `flow-retention` job deletes them with their
journals; stuck runs and failed compensations aren't finished, and stay until someone acts. Both
are settings:

```yaml
pgtasks:
  topics:
    flow.order: { flow.retention: 7d, concurrency: 16 }
  extensions:
    flows.retention-interval: 15m
```

## Retention, ephemeral topics, and partitioned history

Unfinished tasks live in `pgtasks.queue` (self-contained, with no foreign key to history). Finished
tasks are written once (append-only) to `pgtasks.task` on completion, cancellation, discard,
supersede, or expiry.

Finished tasks are maintained by the housekeeping leader, per topic and outcome, counted from
completion: succeeded and cancelled after 30 days, filtered, redundant and expired after 7, failed (discarded
dead letters) never. Change it per topic with `options.retain(Outcome.SUCCEEDED, Retention.ofDays(90))`
or sub-day durations like `Retention.of(Duration.ofHours(6))`, for every topic in `TaskGlobals`, or
per environment with `pgtasks.topics.<t>.retain.succeeded: 90d` (or `6h`, `none`, `forever`).
A retention is from zero (`Retention.none()`) to a thousand years; `retainForever` (or `forever`)
keeps an outcome for good, and anything else fails the build.

- **Ephemeral topics:** `options.ephemeral()` (or `pgtasks.topics.<t>.ephemeral: true`) sets
  `Retention.none()` on `SUCCEEDED`, `FILTERED`, `REDUNDANT`, and `EXPIRED`, so normal completions,
  filters, supersedes, and expiries delete from `pgtasks.queue` without writing any row to `pgtasks.task`. `FAILED`
  and `CANCELLED` keep their configured retention. Combining `ephemeral()` with
  `keepLastOutput(true)` still carries `previousOutput` across tasks via `pgtasks.identifier_state`
  with zero history rows; set `options.lastOutputRetention(Retention.ofDays(90))` (or
  `pgtasks.topics.<t>.last-output-retention: 90d`) to let housekeeping prune idle identifier state
  automatically, or call `admin().purgeIdentifierState(topic, olderThan)` on demand.
- **Unpartitioned history (default):** `pgtasks.task` is a single table cleaned by batched retention
  deletes (up to 30 s per run, rotating across topics; a failing topic is logged and passed over).
  Requires no runtime DDL privileges.
- **Partitioned history (opt-in):** `PostgresHistory.partitioned()` (or Spring
  `pgtasks.history.mode=partitioned`) provisions `pgtasks.task` as `PARTITION BY RANGE (completed_at)`
  on a fresh schema. During housekeeping, the leader pre-creates upcoming partitions, optionally
  evacuates `Retention.forever()` outcomes and configured `archive-topics` into
  `pgtasks.task_archive` (a first-class `V001` table included in `pgtasks.task_view` and read
  transparently by `admin().find(id)`, `admin().flow(...)`, `admin().finished(...)`, `deleteTopic`,
  the endpoint, and the dashboard from **every** node, even admin/producer nodes running with default
  unpartitioned settings), and drops expired partitions in O(1) via
  `DETACH PARTITION CONCURRENTLY` + `DROP TABLE`. Because `pgtasks.queue` holds unfinished tasks
  independently with no foreign key to `pgtasks.task`, stuck or dead-lettered tasks never pin old
  history partitions.

#### Moving an existing unpartitioned `pgtasks.task` to partitioned history

`PostgresHistory.partitioned()` refuses to run against an existing unpartitioned `pgtasks.task`
table so a rolling deploy never surprises a live database. Because `pgtasks.queue` has no foreign
key to `pgtasks.task`, switching an existing database during a brief maintenance window is
straightforward:

1. Stop processing nodes (or pause every topic and let active batches drain).
2. Rename `pgtasks.task` to `pgtasks.task_old` (and drop `pgtasks.task_view` temporarily).
3. Create the partitioned `pgtasks.task` table with `PRIMARY KEY (completed_at, id)` and its
   indexes (`task_id_idx`, `task_identifier_idx`, `task_reference_idx`, `task_group_idx`, `task_root_idx`,
   `task_created_brin`, `task_topic_completed_idx`, `task_completed_idx`). `pgtasks.task_archive`
   is already created by `V001`.
4. Start nodes with `pgtasks.history.mode=partitioned` — startup pre-creates the current and
   upcoming partitions and reapplies `R__task_view.sql`.
5. Backfill any rows you still need from `pgtasks.task_old` into `pgtasks.task` (or
   `pgtasks.task_archive`) in batches, then `DROP TABLE pgtasks.task_old`.

If retention empties `pgtasks.task` (or a partition) and Postgres analyzes it before vacuum gives
its pages back, the statistics say the table has pages but no rows. Until the next analyze, the
planner can then read every task for a lookup. So the engine checks at start and with each count
snapshot (every minute on the leader), and runs `ANALYZE` when the statistics say empty and a row
exists. The role the application connects as needs to own the table for that; otherwise Postgres
skips it with a warning and autovacuum repairs the statistics after about 50 new tasks.

## Connections

Each node uses the application's `DataSource`:

- Claims and completions use a connection each, at most `maxInFlightBatches` at once: by default
  half the pool, up to 8 (5 with Spring Boot's default pool of 10). Handlers hold no connection
  of the engine's while they run.
- Housekeeping uses up to 4: the heartbeat, the regular jobs, retention and topic reloads. Each
  extension job and channel reload runs on a thread of its own and takes a connection while it
  works, so installed extensions can add one each at busy moments.
- Notifications listen on a long-lived connection. With HikariCP it is opened outside the pool;
  with other pools it takes one of the pool's.
- Wake-ups for pushes the engine sees commit take a short transaction of their own, at most one
  every 10 ms per node, whatever the push rate (see below).

A heartbeat that can't get a connection for long enough (10 minutes by default) lets other nodes
requeue this node's tasks. Shortly before that, four heartbeats ahead by default, the node fences
itself: it logs an error, stops claiming and cancels its running handlers, whose tasks go back
without counting an attempt, and it claims again once a heartbeat gets through. The engine warns
at startup if `maxInFlightBatches` leaves too little room in the pool.

A node can also go silent in the middle of a transaction: a frozen VM, or a network that drops
packets without closing the connection, as a failover or a NAT timing out a flow does. Postgres
keeps such a transaction, and its locks, until its TCP keepalive gives up, which takes hours by
default. So the transactions of the store's own that hold locks other nodes wait for (a claim,
which under a `SINGULAR_*` ordering holds its topic's lock until it commits, a lease renewal, the
identifier locks of a completion's downstream `SUPERSEDE` or `REPLACE` work, and the cluster rate
limit's counter) set `idle_in_transaction_session_timeout` to one minute
(`PostgresTaskStore.STUCK_TRANSACTION_TIMEOUT`) with their first statement, at no extra round
trip: past it, Postgres ends the session and the locks go with it. Statements of the store's own
transactions wait at most five minutes for a reply (`NETWORK_TIMEOUT`, a socket timeout on the
connection while the store uses it), so a reply lost on a silent connection fails the statement
instead of holding a topic's poller forever. A smaller `socketTimeout` in the JDBC URL wins.
Transactions an application pushes in are the application's, and keep its settings.

LISTEN needs a session. Behind PgBouncer in transaction mode, give notifications a direct
connection (`builder.notifier(new PostgresNotifier(...))`) or turn them off with
`pgtasks.notifications=false`; polling still finds the work, within the poll interval. Use
`validate` there too, since the built-in runner's advisory lock is per session.

### Wake-ups and the notify lock

Postgres serializes the commits of all transactions that sent a `NOTIFY`, behind one
database-wide lock held until the commit is flushed. A notification sent inside every pushing
transaction would cap a busy application's commit rate near one commit per WAL flush (measured at
about 500 a second on a 2 ms flush, against over 4,000 without the notification), and
show up as slow commits across the whole database, waiting in `Lock:object` on `pg_database`.
Pushes as described next commit as fast as with no notification at all; see the
[benchmark](benchmarks/2026-11-22-notify-and-throughput.md).

So pushes the engine sees commit don't notify inside the transaction: `tasks.push(...)` in a
bound transaction (Spring, `JdbcTransactions`), `tasks.independently()`, and downstream work
staged with `task.push(...)`. After the commit the engine wakes its own workers and sends the
notification from a short transaction of its own: at once after a quiet spell, then at most once
every 10 ms per node, covering every topic pushed to meanwhile. A node that stops between the
commit and the notification loses that wake-up; other nodes find the task at their next poll.

Pushes the engine doesn't see commit still notify at their commit, through the queue's insert
trigger: `tasks.on(connection)` and rows inserted with plain SQL. They never lose a wake-up, but
they queue for the lock. If an application pushes that way from many concurrent transactions,
push with `tasks.push(...)` in a bound transaction instead.

## Deploys and shutdown

- On shutdown the engine stops claiming, lets running batches finish for
  `pgtasks.shutdown-timeout` (20 s), then hands back what is left without counting an attempt.
  Cancelled handlers get 5 s more, for every topic together. Keep the timeout about 10 s below
  the time the platform waits before it kills the process (`terminationGracePeriodSeconds`, 30 s
  by default in Kubernetes): a node killed before it hands its tasks back keeps them until it
  counts as dead, 10 minutes by default, and under a `SINGULAR_*` ordering their identifiers wait
  as long.
- Rolling deploys are safe: nodes of old and new versions share the schema, which records the
  oldest library version it stays compatible with. A feature a release adds may need every node
  to have it, though, as [pausing a topic](#pausing-a-topic) does: the changelog says when.
- A deleted topic stops on every node within about a second through LISTEN/NOTIFY, and within one
  heartbeat (15 s) otherwise.
- One node at a time holds the housekeeping lease (four heartbeats long), which moves to another
  node if it stops renewing it.
- A node that dies without stopping (`kill -9`, an OOM kill, a lost VM) keeps its claims until it
  counts as dead: no heartbeat for the expiry, 10 minutes by default. Then another node requeues
  its tasks. Under a `SINGULAR_*` ordering those tasks also hold back every later task for their
  identifiers until then. `pgtasks.node-expiry` shortens it, and `pgtasks.heartbeat` sets how
  often a node writes that it is alive (15 s); both override a `TaskGlobals` bean. Each node
  records its expiry when it registers and is judged by it, whichever node requeues, so nodes may
  differ: during a rolling deploy that changes it, or in services that share a schema. Keep the
  expiry several heartbeats long, so a short pause or a slow database doesn't count as death:

  ```yaml
  pgtasks:
    heartbeat: 5s
    node-expiry: 2m
  ```
- A node that stops gracefully removes its row from `pgtasks.node`, so the endpoint and the
  dashboard list only live nodes and ones that died. Each start registers a new row.
- A node is named `<spring.application.name>@<host>`, where the application name defaults to
  `pgtasks` if `spring.application.name` is unset. The host is `HOSTNAME` (the pod's name in
  Kubernetes) or the machine's name; if host lookup fails, it defaults to `unknown-host`. This
  lets instances of one deployment tell apart.
  `pgtasks.node` names it yourself.

## Logging

The library logs through the SLF4J 2 API and brings no backend: Spring Boot's Logback picks it
up without any setup, and elsewhere any SLF4J provider on the classpath does (without one, SLF4J
prints a warning and drops the messages). Loggers are named after the classes, under
`io.github.khopland.pgtasks`. INFO covers lifecycle events such as topics starting and
stopping, schema migrations and lease changes.

## Spring Boot properties

Every property the starter reads, with its default. The Javadoc of `TaskProperties`,
`TaskDashboardProperties` and `TaskEndpointProperties` says more about each, and IDEs complete
them from the starter's metadata.

| Property | Default | What |
|---|---|---|
| `pgtasks.enabled` | `true` | `false` for a node that only pushes: it applies the schema and registers its topics, but claims nothing, runs no housekeeping and listens for no notifications. |
| `pgtasks.processing.include` | none (every topic) | Processes only these registered topics: names, or patterns with `*` such as `reports.*`. The others stay registered and take pushes; see [one application, several deployments](patterns.md#one-application-several-deployments). |
| `pgtasks.processing.exclude` | none | Doesn't process these registered topics (names or patterns); wins over `include`. An entry of either that matches no topic fails startup. |
| `pgtasks.store` | `postgres` | `memory` keeps the tasks in memory, for local runs and tests ([Testing](testing.md#spring)). Never chosen on its own. |
| `pgtasks.schema-mode` | `migrate` | `migrate`, `validate` or `none`; see [the schema](#the-schema). |
| `pgtasks.schema` | `pgtasks` | The schema the tasks live in; see [naming the schema](#naming-the-schema). |
| `pgtasks.node` | `<spring.application.name>@<host>` | This node's name in `pgtasks.node`, the endpoint and the dashboard. The application name defaults to `pgtasks`; the host defaults to `unknown-host` if lookup fails. |
| `pgtasks.version` | the build's version | The application's version, recorded with the node. Read from `BuildProperties` (the `build-info` goal of the Spring Boot plugin) when not set. |
| `pgtasks.heartbeat` | `15s` | How often a node records that it is alive. |
| `pgtasks.node-expiry` | `10m` | How long a node may stay silent before another requeues its tasks; see [deploys and shutdown](#deploys-and-shutdown). |
| `pgtasks.notifications` | `true` | Wake workers through `LISTEN`/`NOTIFY`; `false` relies on polling alone. |
| `pgtasks.shutdown-timeout` | `20s` | How long running batches may finish when the application stops. |
| `pgtasks.max-payload-length` | none (unlimited) | Maximum encoded payload length in characters allowed on any push, coalesce, or merge; rejects oversized payloads before writing to the store. |
| `pgtasks.topics.<topic>.<setting>` | | A topic's settings per environment: `concurrency`, `batch-size`, `ordering`, `max-active-per-group`, `poll-interval`, `batch-deadline`, `keep-last-output`, `last-output-retention`, `ephemeral`, `retry.*`, `retain.<outcome>` ([where settings come from](concepts.md#where-settings-come-from)), and extensions' per-topic settings (including `breaker.scope=local\|cluster`, and a feed's `feed.page-size` and `feed.poll-interval` on its topic `feed.<name>`). |
| `pgtasks.history.mode` | `unpartitioned` | `unpartitioned` or `partitioned` (`PARTITION BY RANGE (completed_at)` on a fresh schema). |
| `pgtasks.history.partition-duration` | `1d` | Span of each range partition when `pgtasks.history.mode=partitioned`. |
| `pgtasks.history.partitions-ahead` | `7` | Number of upcoming partitions kept pre-created ahead of now. |
| `pgtasks.history.evacuate-to-archive` | `true` | Evacuate `Retention.forever()` outcomes and `archive-topics` into `pgtasks.task_archive` before dropping an expired partition. |
| `pgtasks.history.archive-topics` | none | Topic names whose finished rows are always evacuated to `pgtasks.task_archive` before their partition is dropped. |
| `pgtasks.extensions.<name>` | | An extension's engine-wide setting, such as `recurring.interval` or `feeds.keeper-interval`. |
| `pgtasks.mdc-headers` | none | MDC keys that follow the work; see [tracing and correlation](#tracing-and-correlation). |
| `pgtasks.testing` | `false` | Adds a `TaskTester` bean, for tests. |
| `pgtasks.dashboard.enabled` | `false` | Serves the [dashboard](#dashboard). |
| `pgtasks.dashboard.path` | `/pgtasks` | Where the dashboard is. |
| `pgtasks.dashboard.endpoint` | | The tasks endpoint as the browser reaches it, behind a proxy that rewrites paths. |
| `pgtasks.dashboard.api` | `actuator` | `dashboard` serves the endpoint's operations next to the page, for an Actuator port the browser can't reach. |
| `management.endpoint.tasks.access` | `unrestricted` | Whether the tasks endpoint is available; set to `none` to disable it. |
| `management.endpoint.tasks.cache.time-to-live` | `0ms` | How long endpoint responses may be cached. |
| `management.endpoint.tasks.roles` | | With `when-authorized`, the roles that see them; any authenticated user if empty. |
| `management.endpoint.tasks.show-values` | `never` | Who sees payloads, outputs and error messages: `never`, `when-authorized` or `always`. |
| `management.endpoint.tasks.write-roles` | | Roles allowed to run mutating operator actions (`revive`, `discard`, `release`, `run-now`, `cancel`, `pause`, `resume`, `purge`, `delete` and extension actions); any caller the endpoint's security lets through if empty. |

A topic or setting under `pgtasks.topics` or `pgtasks.extensions` that no code defines fails
startup.
