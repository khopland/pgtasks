"""A pgtasks worker in Python: runs handlers for topics, over the SQL functions alone.

    worker = Worker("postgresql://app@localhost/app", name="mailer")

    @worker.handler("invoice.send")
    def send(task):
        mail(json.loads(task.payload))

    worker.run()

A handler that returns finishes its task as succeeded, with what it returns (a string, or None) as
the output. One that raises fails it: retried with a backoff that doubles from `backoff` up to
`max_backoff`, a dead letter after `max_attempts` attempts, or at once for a `DeadLetter`.

The worker claims when a push wakes it (LISTEN on the schema's ready channel) and at least every
`poll` seconds, beats its heartbeat from a thread of its own, and gives its running tasks back on
shutdown (Ctrl-C or SIGTERM). Needs psycopg 3. Copy it into your project: it is a starting point,
not a published package.
"""

from __future__ import annotations

import logging
import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable, Optional

import psycopg

log = logging.getLogger("pgtasks")


@dataclass(frozen=True)
class Task:
    topic: str
    id: int
    claim: int
    identifier: str
    attempt: int
    payload: Optional[str]
    payload_type: Optional[str]
    reference: Optional[str]
    headers: dict
    group: Optional[str]
    created_at: datetime


class DeadLetter(Exception):
    """Raised by a handler for a failure no retry fixes: the task becomes a dead letter at once."""


class Worker:
    def __init__(self, dsn: str, name: str, schema: str = "pgtasks", batch: int = 10, poll: float = 30.0,
                 expiry: timedelta = timedelta(minutes=1), max_attempts: int = 5,
                 backoff: timedelta = timedelta(seconds=5), max_backoff: timedelta = timedelta(minutes=10)):
        if not schema.isidentifier() or schema != schema.lower():
            raise ValueError(f"schema must be a plain lowercase name, not {schema!r}")
        self.dsn, self.name, self.schema = dsn, name, schema
        self.batch, self.poll, self.expiry = batch, poll, expiry
        self.max_attempts, self.backoff, self.max_backoff = max_attempts, backoff, max_backoff
        self.handlers: dict[str, Callable[[Task], Optional[str]]] = {}
        self.stopping = threading.Event()
        self.woken = threading.Event()
        self.id: Optional[int] = None

    def handler(self, topic: str):
        def register(function: Callable[[Task], Optional[str]]):
            self.handlers[topic] = function
            return function
        return register

    def stop(self, *_):
        self.stopping.set()
        self.woken.set()

    def run(self):
        if not self.handlers:
            raise ValueError("no handlers")
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, self.stop)
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            self.id = conn.execute(f"SELECT {self.schema}.register_worker(%s, %s, %s)",
                                   (self.name, self.expiry, list(self.handlers))).fetchone()[0]
            log.info("worker %s registered as %d for %s", self.name, self.id, ", ".join(self.handlers))
            threads = [threading.Thread(target=self._beat, daemon=True), threading.Thread(target=self._listen, daemon=True)]
            for thread in threads:
                thread.start()
            try:
                while not self.stopping.is_set():
                    self.woken.clear()
                    if not self._round(conn):
                        self.woken.wait(self.poll)
            finally:
                released = conn.execute(f"SELECT {self.schema}.unregister_worker(%s)", (self.id,)).fetchone()[0]
                log.info("worker %d stopped, gave back %d tasks", self.id, released)

    def _round(self, conn) -> bool:
        """Claims and runs one batch per topic; true if any topic had work, so the next round starts at once."""
        busy = False
        for topic, handle in self.handlers.items():
            if self.stopping.is_set():
                break
            rows = conn.execute(
                f"SELECT task_id, claim, identifier, attempt, payload, payload_type, reference, headers, group_key, created_at"
                f" FROM {self.schema}.claim(%s, %s, %s)", (self.id, topic, self.batch)).fetchall()
            busy |= len(rows) == self.batch
            for row in rows:
                task = Task(topic, *row[:7], row[7] or {}, row[8], row[9])
                self._run(conn, handle, task)
        return busy

    def _run(self, conn, handle, task: Task):
        try:
            output = handle(task)
        except Exception as error:
            dead = isinstance(error, DeadLetter) or task.attempt >= self.max_attempts
            retry_in = None if dead else min(self.backoff * 2 ** (task.attempt - 1), self.max_backoff)
            log.warning("task %d (%s %s) failed, %s: %s", task.id, task.topic, task.identifier,
                        "a dead letter" if dead else f"retrying in {retry_in}", error)
            kept = conn.execute(f"SELECT {self.schema}.fail(%s, %s, %s, %s, %s, %s)",
                                (self.id, task.id, task.claim, str(error) or type(error).__name__, retry_in,
                                 type(error).__name__)).fetchone()[0]
        else:
            kept = conn.execute(f"SELECT {self.schema}.complete(%s, %s, %s, %s)",
                                (self.id, task.id, task.claim, output)).fetchone()[0]
        if not kept:
            log.warning("task %d was taken over by another node before it finished here", task.id)

    def _beat(self):
        interval = self.expiry.total_seconds() / 4
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            while not self.stopping.wait(interval):
                if not conn.execute(f"SELECT {self.schema}.heartbeat(%s)", (self.id,)).fetchone()[0]:
                    log.error("worker %d was deleted as dead; stopping", self.id)
                    self.stop()

    def _listen(self):
        while not self.stopping.is_set():
            try:
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    conn.execute(f"LISTEN {self.schema}_ready")
                    for _ in conn.notifies():
                        self.woken.set()
                        if self.stopping.is_set():
                            return
            except psycopg.OperationalError as error:
                log.warning("lost the wake-up connection, polling meanwhile: %s", error)
                time.sleep(5)
