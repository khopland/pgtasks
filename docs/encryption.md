# Encrypting payloads

`pgtasks-crypto` encrypts what codecs store. A task's payload, its row in the history and as a
dead letter, and a workflow's input, output, step results, published values and signals are kept
as ciphertext, in Postgres and in its backups. Keys rotate, and a key per subject (a customer, a
tenant, a taxpayer) lets you erase a subject's data everywhere it is stored by deleting the key:
crypto-shredding.

It uses AES-GCM from the JDK and depends on no key-management service. Where keys live is up to
you: `KeyRing` keeps them in memory, and a `KeyProvider` of your own keeps them in a table, a
vault or a KMS.

```java
KeyRing keys = KeyRing.create().add("2026-12", System.getenv("PGTASKS_KEY_2026_12"));   // Base64, 32 bytes
PayloadEncryption encryption = PayloadEncryption.builder(keys)
    .subject(SubjectResolver.identifierPrefix('/'))   // "customer-42/order-7" belongs to customer-42
    .build();

TaskEngine engine = TaskEngine.builder()
    .dataSource(dataSource)
    .codecs(encryption.codecs(new JacksonPayloadCodecs()))          // every type without a codec of its own
    .codec(String.class, encryption.codec(PayloadCodec.string()))   // strings, which JSON doesn't take
    .build();
```

With the Spring Boot starter, the same as beans:

```java
@Bean
PayloadCodecs payloadCodecs(JsonMapper mapper, PayloadEncryption encryption) {
    return encryption.codecs(new JacksonPayloadCodecs(mapper));
}

@Bean
TaskConfigurer encryptedStrings(PayloadEncryption encryption) {
    return tasks -> tasks.codec(String.class, encryption.codec(PayloadCodec.string()));
}
```

A codec you give for one type is wrapped the same way: `codec(Invoice.class,
encryption.codec(invoiceCodec))`. Compress before encrypting, never after, since ciphertext
doesn't compress: `encryption.codec(PayloadCodec.gzip(json))`.

## What is stored

Each value is stored as text:

```
pgtasks-enc:v1:<key id>:<Base64 of a 12-byte nonce, the ciphertext and a 16-byte tag>
```

The key id and the length of the value are in clear; the value isn't. The prefix and key id are
authenticated with the ciphertext, so a value can't be moved under another key id, and a value
changed in the database fails to decode instead of decoding to something else. A value is about a
third larger than its plaintext, plus some 70 characters with `KeyRing`'s key ids.

A random nonce per value is safe for about four billion values per key. Rotate a shared key well
before that.

## Keys and rotation

A `KeyProvider` answers two questions: which key encrypts a new value (`encryptionKey(subject)`),
and which key has this id (`decryptionKey(id)`). Every value carries the id of the key that
encrypted it, so rotation is giving out a new key for new values while still finding the old
ones:

```java
String id = keys.rotate();          // a new random shared key encrypts from now on
keys.add("2027-01", base64).use("2027-01");   // or one from your configuration
keys.rotate("customer-42");         // a new key for one subject
```

Values encrypted with an old key stay readable as long as the provider finds it. pgtasks doesn't
re-encrypt stored values. Keep an old key until nothing stored uses it: until the queue has moved
on and retention has deleted the history and finished runs it encrypted. On Postgres, this counts
the values per key:

```sql
SELECT split_part(payload, ':', 3) AS key_id, count(*)
FROM pgtasks.task WHERE payload LIKE 'pgtasks-enc:v1:%' GROUP BY 1;
```

The same works on `flow_run.input` and `output`, `flow_event.result` and `flow_signal.payload`.

`KeyRing` makes subject keys when a subject's first value is encrypted, and keeps them only in
memory: when the process stops they are gone, and so is every value they encrypted. That suits
tests, and shared keys from configuration. For subject keys that last, implement `KeyProvider`
over a table of your own, each subject's key wrapped (encrypted) by a key from your KMS or vault,
and cache what it reads. Both methods are called for every value encoded or decoded, from many
threads. A provider that caches must drop a deleted key on every node.

Key ids are written in clear in front of every value: make them opaque. Never use the subject
itself as a key id when it is personal data, such as an e-mail address. `KeyRing`'s ids are
random.

## Subjects

A `SubjectResolver` says whose data a value is, from the value or from where it is stored. The
engine sets a `PayloadContext` while it encodes a payload: the topic, the task's identifier, and
the headers the push gave it. A workflow sets its driver topic (`flow.<name>`) and the run's key
for every value of the run.

| Resolver | Subject |
|---|---|
| `SubjectResolver.none()` (the default) | none: every value is encrypted with the shared key |
| `identifier()` | the task's identifier, or the run's key |
| `identifierPrefix('/')` | the part before the first `/`: `customer-42` for `customer-42/order-7` |
| `header("tenant")` | a header of the task; workflow values have none |
| `(context, value) -> ...` | anything, such as a field of the payload |

Choose one that gives the same subject for every value of a subject, however it is stored, or a
shredding misses some. A workflow's step results are often plain strings and numbers, with nothing
in them that says whose they are, so for workflows, put the subject in the run's key. Values with
no subject (`null`) use the shared key, which isn't shredded with anyone.

## Crypto-shredding

Deleting a subject's keys makes every value encrypted with them unreadable. The values stay where
they are, in the queue, the history, dead letters, workflow journals and backups, until retention
deletes them, but nobody can read them. You don't have to find them first.

```java
keys.shred("customer-42");   // with your own provider: delete the subject's keys, on every node
```

A later value of the same subject gets a new key, and is readable.

Reading a shredded value throws `PayloadShreddedException`, with the id of the deleted key. Each
place that reads one has a set outcome. None retries, and none dead-letters:

| Where | What happens |
|---|---|
| A task about to run | Its handler isn't called. The task finishes `filtered`, with the output `Its payload is shredded: key <id> was deleted`. No attempt is counted and nothing is pushed downstream. A dead letter that is revived after shredding finishes the same way. |
| `pushAndAwait` on such a task | Returns null, as for any filtered task. |
| A coalescing push (`merge`) onto a waiting task with a shredded payload | The pushed payload replaces it, since there is nothing to merge it with. |
| A workflow run that reads one, on its next activation | The run ends `FAILED` with the error `The run's data is shredded: ...`. Its compensations don't run, since they would need the same data. The driver task succeeds. `RunHandle.await` throws `RunFailedException`. |
| A finished run's output or published values | `RunHandle.await`, `result()` and `query` throw `PayloadShreddedException`. |
| The dashboard and operator API | They show what is stored, the ciphertext, never plaintext; see below. |

`PayloadEncryption.isShredded(stored)` says whether a stored value's key is gone, for a view of
your own.

## Operators and the dashboard

The dashboard and the operator API mask payloads unless the caller may see values
(`show-values`). With encryption, a caller who may see values sees the stored text, the
ciphertext with its key id, and never the plaintext. Decrypting is left to the application,
whose code has the keys.

An operator can still change a dead letter's payload: the new payload is typed in the codec's own
format, such as JSON, and stored encrypted, for the subject the resolver picks from the task's
identifier and headers (`PayloadCodec.encodeText`). Ciphertext sent back unchanged is kept as it
is. A signal an operator sends to a workflow run is encrypted with the codec for strings until
the run takes it, then journaled encrypted with the signal's own codec.

## Rolling it out

By default an encrypting codec refuses a value that isn't encrypted, so a task stored in clear
fails to decode and becomes a dead letter. To turn encryption on while tasks and runs stored
before it are still around, read them as they are for a while:

```java
PayloadEncryption.builder(keys).acceptPlaintext(true).build();
```

Turn it off once the queue has moved on and nothing in clear is read again. While it is on, a
value written in clear by something outside the codecs, such as `pgtasks.push` from SQL, is
accepted as well.

Every node that pushes to or runs an encrypted topic needs the encrypting codec and the keys. A
node without them fails to decode the ciphertext, or, with a plain string codec, takes it for the
payload.

## What is encrypted, and what isn't

With codecs wrapped as above, for every type that is stored:

| Encrypted | Where |
|---|---|
| Task payloads: queued, delayed, suspended, running, finished, dead letters, archived | `task.payload` (and the history partitions and archive) |
| Payloads an operator edits, tasks replayed (copied as stored) | `task.payload` |
| A workflow's input and output, also on `continueAsNew` and for child runs | `flow_run.input`, `flow_run.output` |
| Step, call, transact and branch results, signals received, published values | `flow_event.result`, `flow_state` |
| Signals waiting to be taken, from code and from operators | `flow_signal.payload` |
| Payloads made from feeds, recurring schedules, fan-in joins, any push | `task.payload`, as any push |

Not encrypted. Keep personal data out of these, or encrypt it yourself:

- **Identifiers, keys and names**: task identifiers, dedup keys, references, group keys, topic
  names, workflow run keys, step and signal names, published keys, signal dedup keys. They are
  indexed, compared and shown, so they stay in clear. A subject in an identifier is in clear too:
  use an opaque id (`customer-42`), not a name or an e-mail address.
- **Headers**, which extensions and SQL read. Their values are in clear in `task.headers`.
- **A handler's output** (`Decision.success(output)`), which is text the handler writes, not a
  codec. `encryption.encrypt(text, subject)` and `decrypt` encrypt it under the same keys.
- **Errors**: `task.error`, `flow_run.error` and `flow_event.error` hold exception messages and
  stack traces as thrown. A message that quotes a payload stores that part of it in clear. Keep
  values out of exception messages.
- **What a workflow journals that isn't a value**: `flow.now()`, `uuid()` and the seed of
  `random()`, the times of sleeps and timeouts, cancel reasons.
- **Extensions' data** (`ExtensionData`): fan-in's barrier counts, outcomes and identifiers;
  feed cursors and audit records; recurring schedules; rate-limit and circuit-breaker counters.
  None of them holds payloads.
- **SQL**: `pgtasks.push` and table triggers write payloads in clear, since they run in Postgres
  without the codec or the keys, and workers in other languages over `pgtasks.claim` read the
  ciphertext. An encrypting codec refuses such payloads unless `acceptPlaintext` is on, and the
  tasks become dead letters.
- **Observers and logs**: a `TaskObserver` of your own sees decoded payloads and could log them.
  pgtasks doesn't log payloads. `mdcHeaders` copies header values into the MDC.

The keys themselves are outside pgtasks: a backup of the database with the keys beside it is a
backup in clear.
