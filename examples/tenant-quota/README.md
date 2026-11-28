# Tenant quota: an extension of your own

A pgtasks extension written outside pgtasks, against its published API only, the way a team adds
a feature the library doesn't have. [`TenantQuota`](src/main/java/com/example/quota/TenantQuota.java)
holds each tenant to a number of pushes a day per topic, and refuses a push that would go past it.

```java
TaskEngine engine = TaskEngine.builder()
    .dataSource(dataSource)
    .extension(new TenantQuota())                         // tenants by the "tenant" header
    .configure("orders", tasks -> tasks.eachTask(ORDERS, this::handle,
        options -> options.set(TenantQuota.PER_DAY, 1_000L)))
    .build();
```

With Spring, make it a bean, and set the quota in YAML: `pgtasks.topics.orders.quota.per-day: 1000`.

It uses four parts of the [extension API](../../docs/extensions.md):

- a **per-topic setting**, `quota.per-day`;
- a **push hook**, which counts each tenant's pushes in the extension's **data**, in the push's own
  transaction: a refused push writes nothing, and a push that rolls back isn't counted;
- a **leader job** that forgets earlier days' counts;
- an **operator view**, "Tenant quotas today", in the endpoint and the dashboard, with Reset on
  each tenant.

It keeps no table of its own: the counts are entries of its data, in the engine's
`extension_data` table on Postgres and in memory on the in-memory store, so it works on both
without a line of store code.

## Testing it on every store

[`TenantQuotaTest`](src/test/java/com/example/quota/TenantQuotaTest.java) marks each test
`@EveryStore` (from `pgtasks-junit`): it runs once on the in-memory store and once on Postgres,
on an embedded server, since `pgtasks-postgres` and `pgtasks-test` are test dependencies. No
Docker is needed.

```bash
mvn -f ../../pom.xml install -DskipTests   # pgtasks itself, at the version this example uses
mvn verify
```

The extension API is incubating until pgtasks 1.0: each minor release's changelog says what
changed in it.
