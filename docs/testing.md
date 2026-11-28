# Testing

Handlers are plain code, so most tests need no engine at all. When the queue's behaviour
matters (retries, ordering, what gets pushed downstream), run a real engine on the in-memory
store. It passes the same TCK as Postgres, so ordering, insertion policies, fencing
and retries behave the same. Keep a few tests on Postgres for what only Postgres can
prove: that a push commits and rolls back with your own tables.

## JUnit 5, without Spring

`pgtasks-junit` gives each test a fresh engine on the in-memory store with a manual clock (and,
for extensions, `@EveryStore` runs a test on every store; see [Writing an extension](extensions.md#testing-an-extension)):

```java
class NotifyTasksTest {

    @RegisterExtension
    static TaskEngineExtension engine = TaskEngineExtension.of(new NotifyTasks(new FakeMailer()));

    @Test
    void sends_and_archives(Tasks tasks, TaskTester tester, LocalTransactions transactions) throws Exception {
        transactions.inTransaction(() -> tasks.push(NOTIFY, "anna", "hello"));

        tester.drain(NOTIFY);                       // runs until NOTIFY is done, jumping the clock past retries and delays

        tester.assertPushed(ARCHIVE, 1);
        assertThat(tester.pushedPayloads(ARCHIVE)).containsExactly("sent hello");
    }
}
```

Test methods can take `TaskEngine`, `Tasks`, `TaskTester`, `TaskAdmin`, `ManualClock` and
`LocalTransactions`. `TaskEngineExtension.with(builder -> ...)` sets up anything else, such as
globals or codecs.

### Batch resources that write SQL

A `BatchResource`'s `beforeCommit` writes to the database on the completion's connection. The
in-memory store has no database of its own, so give it one for those writes; the tasks stay in
memory:

```java
@RegisterExtension
static TaskEngineExtension engine = TaskEngineExtension.of(new LedgerTasks()).withDataSource(testDatabase);
```

Each completion that uses the connection opens a JDBC transaction on the data source. It commits
just before the store's own changes and rolls back with them, so a test can check the rows the
handler wrote. Without a data source, using the connection fails with a message saying so.
Outside the extension, `new InMemoryTaskStore(clock, dataSource)` does the same.

## TaskTester

- `awaitIdle()`: waits until nothing is left to do now, without moving the clock.
- `drain(topic)`: runs until nothing in the topic can run, jumping the clock past delays,
  backoffs and the waits of extensions' claim gates (such as a circuit breaker's next probe).
  Suspended tasks, dead letters, a paused topic and one a gate holds for good stay. Every topic
  of the engine runs meanwhile, not only this one, and the clock jumps for all of them: to check
  what waits on a step, push that step's input in the test rather than draining the topic before it.
- `advance(duration)`: moves the clock and runs housekeeping once, as if that much time passed,
  extensions' jobs included, such as recurring tasks that came due.
- `pushed(topic)`, `pushedPayloads(topic)`, `pushedIdentifiers(topic)`, `assertPushed(topic, n)`,
  `assertNothingPushed(topic)`: what was pushed and committed.
- `counts(topic)` and `task(id)`: the queue and one task, as an operator sees them.

## Spring

`pgtasks.store=memory` keeps the tasks in memory. If the application has a `DataSource`, batch
resources' `beforeCommit` writes go to it, as above; without one the application runs with no
database at all. `pgtasks.testing=true` adds a `TaskTester` bean:

```java
@SpringBootTest(properties = {"pgtasks.store=memory", "pgtasks.testing=true"})
class ShippingTest {
    @Autowired Tasks tasks;
    @Autowired TaskTester tester;

    @Test
    void ships_and_invoices() {
        tasks.independently().push(SHIPMENTS, "o-1", new Shipment("o-1"));
        tester.awaitIdle();
        tester.assertPushed(BillingTopics.INVOICES, 1);
    }
}
```
