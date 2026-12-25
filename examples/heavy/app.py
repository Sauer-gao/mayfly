"""A function that is slow to start, as real ones are: it reads a table of prices into memory before its first event."""

import hashlib
import json
import sqlite3
import time

began = time.perf_counter()
# Stands for the model, the index or the framework that a function loads: about two seconds of one processor.
table = sqlite3.connect(":memory:", check_same_thread=False)
table.execute("create table price (sku text primary key, cents integer)")
rows = ((hashlib.sha256(str(n).encode()).hexdigest()[:12], n % 9973) for n in range(600_000))
table.executemany("insert into price values (?, ?)", rows)
table.commit()
LOADED_MS = round((time.perf_counter() - began) * 1000)
print(json.dumps({"loaded_ms": LOADED_MS}))


def handler(event, context):
    sku = hashlib.sha256(str(event.get("n", 7)).encode()).hexdigest()[:12]
    (cents,) = table.execute("select cents from price where sku = ?", (sku,)).fetchone()
    # A request may spoil what it was given: the next one has a table of its own, and finds the price as it was.
    table.execute("update price set cents = -1 where sku = ?", (sku,))
    return {"sku": sku, "cents": cents, "loaded_ms": LOADED_MS}
