# Writing a feed source

`pgtasks-feed` reads a feed through a source: a small interface you implement for whatever the
feed is. The shipped sources (`pgtasks-feed-web`, `pgtasks-feed-sqs`) use nothing else, so a
source of your own is read, moved, paused and replayed like theirs. This page says what a source
must do; [Feeds](extensions.md#feeds) says what the extension does with it.

There are three kinds, by where the feed's position is kept:

| The position is kept | Implement | For | Entries reach topics |
|---|---|---|---|
| by pgtasks, as a cursor | `CursorSource<E, C>` | Atom, JSON Feed, Kafka offsets, a log by byte offset, a table by id, Redis Streams read by id | exactly once; a page whose commit failed is read again |
| by the broker | `AckSource<E, R>` | SQS, RabbitMQ, Pub/Sub, Service Bus, Redis Streams read by a consumer group | once, or again after the broker's timeout if a node dies between the commit and the acknowledgement |
| nowhere | `LiveSource<E>`, read through a `LiveBridge` | Redis Pub/Sub, core NATS, a WebSocket that can't resume | at most once |

Choose a cursor source wherever the feed lets you read from a position: it is the one that can be
moved, replayed and read again after an outage.

## What every source has

Each kind extends `FeedSource`:

- `partitions()`: what to read, each by one node at a time, so partitions are what spreads a feed
  over the cluster: a Kafka topic's partitions, a log's shards, a directory per region. One,
  `"0"`, unless overridden. It is asked when a node starts and on each keeper run (one minute),
  so a source can add partitions while it runs, but not take any away. A partition is a non-blank
  name of at most 120 characters, not starting with `~`.
- `open()` and `close()`: what the source holds on a node, such as a client. Each engine it is
  installed in opens it when it starts and closes it when it stops, so a source shared by two
  engines in one JVM is opened twice and should count.
- `description()`: what it reads, for operators, such as "Kafka topic orders" or "Feed
  https://example.com/releases.atom". The `feeds` view and the dashboard show it as where the feed
  reads. The class's simple name unless overridden; it leaves out secrets, so the shipped sources
  drop a URL's user info and query.

## A cursor source

```java
public interface CursorSource<E, C> extends FeedSource {
    CursorCodec<C> cursors();
    C beginning(String partition) throws Exception;
    Page<E, C> read(String partition, C cursor, int max) throws Exception;
}
```

`read` returns the entries after the cursor, oldest first, at most `max` of them, and the cursor
after the last: `Page.more(entries, next)` when there is more to read at once, `Page.last(entries,
next)` when the next read can wait for the poll interval, and `Page.empty(cursor)` when there is
nothing new. The cursor moves only in the transaction that pushes the tasks made from the page,
so what `read` promises is about reading again:

- **A read is repeatable.** From the same cursor it gives the same entries in the same order, as
  far as the feed still has them. A page whose commit failed is read again, and so is a page read
  by a node that hung: it lost the partition when its claim went stale, and only one of the two
  pages commits.
- **A read has no effects.** It can be repeated, and two nodes can read the same partition at once
  while a hung one catches up. Keep no state that assumes one reader; a cache keyed by cursor is
  fine.
- **A read throws when it can't read.** It is retried from a second up to five minutes, forever: a
  feed is never dead-lettered. Don't turn an error into an empty page, which reads as "nothing
  new", and give network calls a timeout, since a read that hangs holds the partition.
- **Entries are what the feed says.** Map them to tasks in the feed's routing (`into(topic,
  entry -> Creation.of(...))`), not in the source, so the source can be tested alone.

`beginning(partition)` is where a partition is read from before it has a cursor, and after an
operator resets it. `cursors()` stores cursors as text of at most 64 KiB: decoding the text must
give an equal cursor, and text that isn't one must throw `IllegalArgumentException`, since
operators type cursors to seek. `CursorCodec.text()` and `CursorCodec.number()` cover the simple
cases.

### A paged HTTP API

An API that lists events after a sequence number, `GET /events?after=120&limit=100`, answering
`{"events": [{"sequence": 121, ...}], "hasMore": true}`:

```java
public final class EventApiSource implements CursorSource<Event, Long>, Bounded<Event, Long> {

    private final HttpClient http;
    private final URI base;
    private final JsonMapper json;

    public EventApiSource(HttpClient http, URI base, JsonMapper json) { ... }

    @Override
    public CursorCodec<Long> cursors() {
        return CursorCodec.number();
    }

    @Override
    public Long beginning(String partition) {
        return 0L;                                       // before the first sequence number
    }

    @Override
    public Page<Event, Long> read(String partition, Long after, int max) throws Exception {
        URI uri = base.resolve("events?after=" + after + "&limit=" + max);
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10)).build(),
            HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException("GET " + uri + " answered " + response.statusCode());   // retried with backoff
        }
        EventPage page = json.readValue(response.body(), EventPage.class);
        if (page.events().isEmpty()) {
            return Page.empty(after);
        }
        return Page.of(page.events(), page.events().getLast().sequence(), page.hasMore());
    }

    @Override
    public Long after(String partition, Event event) {
        return event.sequence();
    }

    @Override
    public int compare(String partition, Long left, Long right) {
        return Long.compare(left, right);
    }
}
```

The next page starts after the last event's sequence number, so a read from the same cursor asks
for the same page. `Bounded` comes almost free here, and lets operators replay a range. An API
sharded by region would return the regions from `partitions()` and put the partition in the URI.
An API that pages by an opaque link rather than a position has no cursor to resume from on its
own: keep the last entry's id and time as the cursor, and walk the pages back to it, as
`WebFeedSource` does for Atom.

### Composite cursors

A cursor can be anything that `CursorCodec.of(encode, decode)` turns into text and back:

- a segment and an offset into it, `3:1024`, for a log split into rotated files
  ([examples/feed-json-seq](../examples/feed-json-seq/README.md));
- a time and an id, for a feed ordered by time whose entries can share a time (`ItemCursor` in
  `pgtasks-feed-web`): the id breaks ties, so no entry is skipped or read twice;
- one sequence number per shard, for a source that merges shards into one partition.

Make the text stable (the same cursor always gives the same text), since it is what the `feeds`
view shows and operators type back. A composite cursor that is `Bounded` must order totally: the
segment first, then the offset.

### Capabilities

A cursor source can do more for operators by implementing these too:

- **`Bounded<E, C>`**: `after(partition, entry)` is the cursor just after an entry, and
  `compare(partition, left, right)` orders cursors. Replays need it, to stop at their end. The
  cursor after the last entry of a page must be the page's `next`.
- **`TimeSeekable<C>`**: `at(partition, time)` is the cursor before the first entry at or after a
  time, or after the last if there is none. It lets operators seek to a time and replay between
  two.
- **`SeeksToLatest<C>`**: `latest(partition)` is the cursor after the newest entry there is now,
  so operators can skip a backlog.
- **`Lag<C>`**: `behind(partition, cursor)` is how many entries come after a cursor now, such as
  Kafka's end offset less the cursor. The `feeds` view and the `pgtasks.feed.lag` gauge show it,
  so a feed falling behind is seen; keep it cheap, since it is asked for each partition whenever
  the status is read.

## An ack source

```java
public interface AckSource<E, R> extends FeedSource {
    List<Delivery<E, R>> receive(String lane, int max) throws Exception;
    void ack(String lane, List<R> receipts) throws Exception;
    default void nack(String lane, List<R> receipts) throws Exception { }
}
```

`receive` returns at most `max` messages, each with what acknowledges it (`Delivery.of(message,
receipt)`), waiting for one as long as the broker's long polling allows (keep that well under a
minute), or none. pgtasks calls `ack` once the tasks made from them have committed, and `nack`
when that commit rolls back, the routing throws or the node stops; without a `nack`, they come
back when the broker's timeout passes. That timeout must be longer than a receive, push and commit
take, or a message can be received twice at once. The partitions are lanes, each received from by
one node at a time: the number of lanes is how many receivers read the queue at once, and needn't
be anything to the broker. A node that dies between the commit and the `ack` leaves the message to
come back, so give its tasks a dedup key from the message's id.

## A live source

```java
@FunctionalInterface
public interface LiveSource<E> extends FeedSource {
    AutoCloseable subscribe(String partition, Consumer<? super E> sink) throws Exception;
}
```

A feed with no position at all pushes messages to whoever listens, and they are gone for everyone
else. `subscribe` starts listening to a partition, handing each message to `sink` on any thread,
until the handle it returns is closed. pgtasks reads it only through a `LiveBridge`, which makes it
a cursor source:

```java
LiveBridge<String> prices = LiveBridge.builder((partition, sink) -> {
        var subscription = redis.subscribe("prices." + partition, sink);   // your client's subscribe
        return subscription::unsubscribe;
    })
    .buffer(10_000)                               // per partition, between reads; the oldest go first
    .build();
Feeds.of(Feed.builder("prices", prices)
    .into(PRICES, price -> Creation.of("prices", price))
    .pollInterval(Duration.ofMillis(200))         // messages wait in the buffer at least this long
    .build());
```

A node starts listening to a partition when it first reads it, and a read waits up to `waitTime`
(a second) for a message. The cursor names the node's listening, the last message it handed over
and when, so a node that finds another node's cursor written in the last `takeoverAfter` (ten
seconds) leaves the partition to it and stops listening; once a cursor has been still that long,
the next node to read takes the partition over. A node stops listening to a partition it hasn't
read for `idleTimeout` (five minutes).

It is at most once: what arrives while no node listens, what a node buffered when it gives a
partition up or takes one over, and what overflows the buffer is lost, and `dropped()` counts what
a node threw away. Nothing is handed over twice. A live feed can be paused, but it can't be
replayed, and moving its cursor only makes the next node to read take it over. Where losing
messages matters, have the publisher also write somewhere a cursor source can read: a Redis
Stream rather than Pub/Sub, JetStream rather than core NATS.

## Testing a source

`pgtasks-feed-test` has a TCK for each kind. Extend it in a test of your source:

```java
class EventApiSourceTest extends CursorSourceTck<Event, Long> {

    private final FakeEventApi api = new FakeEventApi();         // a fresh feed per test

    @Override
    protected CursorSource<Event, Long> newSource() {
        return new EventApiSource(HttpClient.newHttpClient(), api.start(), JsonMapper.shared());
    }

    @Override
    protected List<String> append(CursorSource<Event, Long> source, String partition, int count) {
        return api.append(partition, count);                     // the ids of what was appended, in order
    }

    @Override
    protected String id(Event event) {
        return event.id();
    }
}
```

`CursorSourceTck` checks pages in order and at most `max` long, repeatable reads, cursors that
come back from their codec the same, an empty feed that keeps its cursor, what `Bounded`,
`TimeSeekable` and `SeeksToLatest` promise (each skipped when the source doesn't implement it),
and a feed read whole and once through `Feeds` with every commit lost once. A source that sees
appends only after a while, as a broker may, overrides `patience()`. Make the test a top-level
class: Surefire doesn't run nested ones.

`AckSourceTck` does the same for an ack source, given a queue whose visibility timeout is a few
seconds (`redelivery()`) and a way to `send` to it. A live source has no TCK, since it promises
nothing to read again; test the source's `subscribe`, and the feed through a bridge with
`MemoryPubSub`.

For an application's tests, `MemoryFeed`, `MemoryQueue` and `MemoryPubSub` are a cursor feed, a
queue and publish and subscribe in memory.

[examples/feed-json-seq](../examples/feed-json-seq/README.md) is a whole source written outside
pgtasks: a log of JSON text sequences in rotated segments, with a composite cursor, `Bounded` and
`SeeksToLatest`, tested with `CursorSourceTck`.
