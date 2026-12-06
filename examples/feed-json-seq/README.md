# A segmented JSON log: a feed source of your own

A feed source written outside pgtasks, against its published API only, the way a team reads a feed
pgtasks has no module for. [`JsonSeqLog`](src/main/java/com/example/feed/JsonSeqLog.java) reads a
log of [JSON text sequences](https://www.rfc-editor.org/rfc/rfc7464) that a producer writes into
rotated segments, one directory per partition:

```
orders/
  eu/000000000000000000.json-seq    written in full, never again
  eu/000000000000000001.json-seq    the newest: appended to
  us/000000000000000000.json-seq
```

```java
Feeds feeds = Feeds.of(Feed.builder("orders-log", new JsonSeqLog(Path.of("/var/log/orders")))
    .into(ORDERS, record -> Creation.of(record.partition() + "/" + record.at(), record.json()))
    .build());

TaskEngine engine = TaskEngine.builder()
    .dataSource(dataSource)
    .extension(feeds)
    .configure("orders", tasks -> tasks.eachTask(ORDERS, this::handle))
    .build();
```

Each directory is a partition, so the feed spreads over the nodes by directory, and a directory
made while it runs becomes a partition on the next keeper run. Each record becomes an `orders`
task in the transaction that moves the feed's cursor past it, so it is pushed once, even when a
node dies midway.

It shows what a source of your own needs, as [Writing a feed source](../../docs/feed-sources.md)
explains:

- a **composite cursor**, [`Position`](src/main/java/com/example/feed/Position.java): the segment
  and the byte offset after the last record read, stored as `segment:offset` by a `CursorCodec`;
- **repeatable reads**: a read from a cursor gives the same records, so a page whose commit fails
  is read again; a record still being written at the end of the newest segment waits for a later
  read;
- **`Bounded`**, so parts of the log can be replayed: each record says where it ends, and
  positions order by segment and then offset;
- **`SeeksToLatest`**, so an operator can skip to the end.

## Testing it with the TCK

[`JsonSeqLogTest`](src/test/java/com/example/feed/JsonSeqLogTest.java) extends `CursorSourceTck`
from `pgtasks-feed-test`, which checks what every cursor source must do: pages in order, repeatable
reads, cursors that come back from their codec the same, what `Bounded` and `SeeksToLatest`
promise, and a feed read whole and once by an engine whose commits are lost. The test gives it a
fresh log per test, a way to append records, and each record's id; segments rotate every four
records, so reads cross from one segment to the next.

```bash
mvn -f ../../pom.xml install -DskipTests   # pgtasks itself, at the version this example uses
mvn verify
```

The feed source API is incubating until pgtasks 1.0: each minor release's changelog says what
changed in it.
