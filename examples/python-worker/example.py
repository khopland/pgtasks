"""Sends invoices pushed by any producer: run with DATABASE_URL set, then push from psql:

    SELECT pgtasks.push('invoice.send', 'invoice-42', '{"invoice": 42, "to": "ada@example.com"}');
"""

import json
import logging
import os

from pgtasks_worker import DeadLetter, Worker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
worker = Worker(os.environ["DATABASE_URL"], name="invoice-mailer", poll=5)


@worker.handler("invoice.send")
def send(task):
    invoice = json.loads(task.payload)
    if "to" not in invoice:
        raise DeadLetter(f"invoice {invoice.get('invoice')} has no address")
    if invoice.get("flaky") and task.attempt == 1:
        raise ConnectionError("SMTP server not reachable")
    logging.info("sent invoice %s to %s (attempt %d)", invoice["invoice"], invoice["to"], task.attempt)
    return f"sent to {invoice['to']}"


if __name__ == "__main__":
    worker.run()
