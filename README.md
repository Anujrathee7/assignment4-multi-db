# Assignment 4: SQL + NoSQL with replication

One Python program (`assignment4.py`) stores the sales transactions CSV across
PostgreSQL (SQL) and MongoDB (NoSQL), lets the user search and modify the
data through a text menu, and keeps shared records in sync with a
replication protocol.

## Running it

Requirements: Python 3.10+, PostgreSQL, MongoDB.

```
pip install pymongo "psycopg[binary]"
python assignment4.py
```

The defaults are PostgreSQL on `localhost:5432` (user `postgres`, password
`admin`) and MongoDB on `localhost:27017`. Override them with environment
variables: `PG_HOST`, `PG_PORT`, `PG_USER`, `PG_PASSWORD`, `MONGO_URI`,
`CSV_FILE`.

The program creates the `assignment_4` database if it is missing. On the
first run it loads `Sales_transactions_2022_2025.csv` (same folder)
automatically. Menu option 9 reloads it.

To run both databases in Docker:

```
docker run -d --name mongo-assignment4 -p 27017:27017 mongo:7
docker run -d --name pg-assignment4 -e POSTGRES_PASSWORD=admin -p 5433:5432 postgres:17
set PG_PORT=5433   (PowerShell: $env:PG_PORT = "5433")
```

## How the data is split

The CSV has 18,045 rows. 45 of them are exact duplicates of another row
(same Transaction_ID, same values), so they are skipped. That leaves 18,000
transactions. These are shuffled with a fixed seed (42), so the split is the
same on every run, and cut into thirds:

| Part | Rows | Stored in |
|---|---|---|
| 1st third | 6,000 | PostgreSQL only |
| 2nd third | 6,000 | MongoDB only |
| 3rd third | 6,000 | both databases |

Each database therefore holds 12,000 transactions, and together they hold
all 18,000.

Both databases store the same fields. PostgreSQL uses typed columns (INTEGER,
NUMERIC, DATE, TIME, TEXT) with `transaction_id` as primary key. MongoDB uses
one document per transaction with a unique index on `Transaction_ID`. Every
record also carries three replication fields:

- `replicated`: true if the record belongs to the shared third
- `version`: starts at 1 and increases on every change
- `updated_at`: UTC time of the last change

## Front end (text menu)

1. **Search all data:** both databases combined. Each result shows where it
   is stored (PostgreSQL, MongoDB or Both). A shared record whose two copies
   currently differ is shown as "Both (out of sync)".
2. **Search PostgreSQL only.**
3. **Search MongoDB only.**
4. **View one transaction:** both copies side by side, with differences
   marked.
5. **Modify a transaction:** pick a field and a new value. The value is
   checked against the field's type. For a shared record, you choose which
   copy to write to: either database can accept writes.
6. **Delete a transaction.**
7. **Replication:** run, pause/resume (simulates an outage between the
   databases), view the log, and run the consistency check.
8. **Statistics:** row counts per database, shared rows, and pending log
   entries.
9. **Reload the CSV.**

Search works on any field:
- **Text, date and time fields:** partial, case-insensitive match (`los ang`,
  `2024-12`).
- **Numeric fields:** a value or a comparison (`5`, `>1000`, `<=2.5`, `!=0`).
- **Empty input:** finds records where the field is missing (for example
  the 3,435 transactions without a Customer_Rating).

## Replication protocol

The protocol is asynchronous, log-based, multi-master replication with
last-writer-wins conflict resolution.

1. **Local write and log.** A change is written to the database the user
   chose, and its `version` goes up by one. If the record is shared, an
   entry is appended to that database's own replication log
   (`replication_log` table in PostgreSQL, `replication_log` collection in
   MongoDB). The entry holds the operation (update/delete), the full new
   record, the version and the timestamp. In PostgreSQL the change and the
   log entry are committed in one transaction.
2. **Propagation.** The replicator reads the pending entries from both logs
   in time order and applies each one to the other database. It runs right
   after every write.
3. **Version check.** An entry is applied only if it is newer than the copy
   in the target database, compared by `(version, updated_at)`. Otherwise it
   is marked `superseded`. This does two things:
   - **Idempotence:** applying an entry twice changes nothing.
   - **Conflict resolution:** if both copies were changed while the databases
     could not talk to each other, the most recent change ends up in both.
4. **No echo.** Replicated changes are written directly to the target, not
   through the normal write path, so they do not create new log entries and
   never bounce back.
5. **Failure handling.** If the target database is unreachable (or
   replication is paused), entries stay `pending` and are retried on the
   next run. No write is lost.
6. **Deletes.** A delete is also a log entry. A delete entry in a
   database's own log works as a tombstone: an older update arriving later
   cannot bring the record back.
7. **Anti-entropy.** The consistency check compares both copies of every
   shared record and copies the newer version over any difference the log
   did not cover. One example is a MongoDB write whose log entry was lost
   because the program crashed between the two operations (MongoDB has no
   multi-document transactions on a standalone server).

### Demo of a conflict

1. Menu 7 → 2: pause replication.
2. Menu 5: change the Order_Status of a shared transaction in PostgreSQL.
3. Menu 5: change the same field of the same transaction in MongoDB.
4. Menu 4: the two copies now differ. Menu 1 shows "Both (out of sync)".
5. Menu 7 → 2: resume. The PostgreSQL entry is `superseded` and the later
   MongoDB change is `applied`, so both copies now hold the MongoDB value.
6. Menu 7 → 3: the log shows both entries and their outcome.
