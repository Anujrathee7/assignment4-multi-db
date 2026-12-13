"""Assignment 4: one dataset split across an SQL database (PostgreSQL) and a
NoSQL database (MongoDB).

- The CSV rows are split so that 1/3 live only in PostgreSQL, 1/3 only in
  MongoDB and 1/3 in both.
- A text menu lets the user search all the data combined, or each database
  on its own, and view any transaction.
- The user can modify and delete transactions.
- Transactions stored in both databases are kept in sync by a log-based
  replication protocol (described in README.md and in the "Replication"
  section of this file).

Connection settings can be changed with environment variables, for example
PG_PORT=5433 or MONGO_URI=mongodb://localhost:27017.
"""

import csv
import os
import random
import re
import sys
from datetime import date, datetime, time, timezone
from decimal import Decimal

import psycopg
import pymongo
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pymongo import ReturnDocument

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

DB_NAME = "assignment_4"
PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": os.getenv("PG_PORT", "5432"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "admin"),
}
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
CSV_FILE = os.getenv(
    "CSV_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "Sales_transactions_2022_2025.csv"),
)
SPLIT_SEED = 42  # fixed seed, so the 1/3 split is the same every time
PAGE_SIZE = 20

POSTGRES = "postgres"
MONGODB = "mongodb"
DB_LABEL = {POSTGRES: "PostgreSQL", MONGODB: "MongoDB"}

# The CSV columns and their types: text, int, num (decimal), date, time.
KEY = "Transaction_ID"
COLUMNS = [
    ("Transaction_ID", "text"), ("Order_ID", "text"), ("Customer_ID", "text"),
    ("Customer_Name", "text"), ("Customer_Age", "int"), ("Customer_Gender", "text"),
    ("Customer_Segment", "text"), ("Order_Date", "date"), ("Order_Time", "time"),
    ("Sales_Channel", "text"), ("Store_ID", "text"), ("Store_Name", "text"),
    ("Country", "text"), ("Region", "text"), ("City", "text"),
    ("Product_ID", "text"), ("Product_Name", "text"), ("Product_Category", "text"),
    ("Product_Subcategory", "text"), ("Quantity", "int"), ("Unit_Price", "num"),
    ("Discount_Percentage", "num"), ("Sales_Amount", "num"), ("Cost_Amount", "num"),
    ("Profit", "num"), ("Payment_Method", "text"), ("Order_Status", "text"),
    ("Shipping_Method", "text"), ("Delivery_Days", "int"), ("Return_Flag", "text"),
    ("Return_Reason", "text"), ("Sales_Representative", "text"), ("Promotion_Code", "text"),
    ("Customer_Rating", "num"), ("Inventory_Level", "int"), ("Order_Year", "int"),
]
FIELD_TYPES = dict(COLUMNS)
FIELDS = [name for name, _ in COLUMNS]
EDITABLE_FIELDS = [name for name in FIELDS if name != KEY]
PG_TYPES = {"text": "TEXT", "int": "INTEGER", "num": "NUMERIC", "date": "DATE", "time": "TIME"}

# Every record also carries replication metadata, in both databases:
#   replicated  True if the record belongs to the third stored in both databases
#   version     increases by one on every change
#   updated_at  time of the last change (UTC)
META = ["replicated", "version", "updated_at"]

# Connections, opened by connect()
pg_conn = None
mongo_client = None
mongo_collection = None
mongo_log = None

# When paused, writes still succeed but are only queued in the replication
# log. This simulates a network outage between the two databases.
replication_paused = False


def pg_col(field):
    return field.lower()


def now_utc():
    """Current UTC time, cut to milliseconds (the precision MongoDB stores)."""
    now = datetime.now(timezone.utc)
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


# ---------------------------------------------------------------------------
# Connections and schema
# ---------------------------------------------------------------------------

def connect():
    global pg_conn, mongo_client, mongo_collection, mongo_log
    ensure_pg_database()
    pg_conn = psycopg.connect(**PG_CONFIG, dbname=DB_NAME, autocommit=True, row_factory=dict_row)
    mongo_client = pymongo.MongoClient(MONGO_URI, tz_aware=True, serverSelectionTimeoutMS=5000)
    mongo_client.admin.command("ping")
    mongo_db = mongo_client[DB_NAME]
    mongo_collection = mongo_db["transactions"]
    mongo_log = mongo_db["replication_log"]


def ensure_pg_database():
    """Create the assignment_4 database if it does not exist yet."""
    with psycopg.connect(**PG_CONFIG, dbname="postgres", autocommit=True) as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", [DB_NAME]).fetchone()
        if not exists:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(DB_NAME)))


def create_schemas(drop=False):
    columns = ",\n    ".join(
        f"{pg_col(name)} {PG_TYPES[kind]}" + (" PRIMARY KEY" if name == KEY else "")
        for name, kind in COLUMNS
    )
    with pg_conn.transaction():
        if drop:
            pg_conn.execute("DROP TABLE IF EXISTS transactions, replication_log")
        pg_conn.execute(f"""
            CREATE TABLE IF NOT EXISTS transactions (
                {columns},
                replicated BOOLEAN NOT NULL DEFAULT FALSE,
                version INTEGER NOT NULL DEFAULT 1,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )""")
        pg_conn.execute("""
            CREATE TABLE IF NOT EXISTS replication_log (
                id SERIAL PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                operation TEXT NOT NULL CHECK (operation IN ('update', 'delete')),
                payload JSONB,
                version INTEGER NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL,
                origin TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                applied_at TIMESTAMPTZ
            )""")
    if drop:
        mongo_collection.drop()
        mongo_log.drop()
    mongo_collection.create_index(KEY, unique=True)
    mongo_log.create_index("status")


# ---------------------------------------------------------------------------
# Loading the CSV
# ---------------------------------------------------------------------------

def convert_value(kind, raw):
    """Turn a text value (from the CSV or the user) into its typed value."""
    raw = raw.strip()
    if raw == "":
        return None
    if kind == "int":
        number = float(raw)  # the CSV writes whole numbers as "28.0"
        if not number.is_integer():
            raise ValueError(f"'{raw}' is not a whole number")
        return int(number)
    if kind == "num":
        return float(raw)
    if kind == "date":
        return datetime.strptime(raw, "%Y-%m-%d").date().isoformat()
    if kind == "time":
        return datetime.strptime(raw, "%H:%M:%S").strftime("%H:%M:%S")
    return raw


def read_csv():
    """Read the CSV into typed records and drop exact duplicate rows."""
    with open(CSV_FILE, mode="r", newline="", encoding="utf-8") as csvfile:
        rows = list(csv.DictReader(csvfile))
    records, seen = [], set()
    for row in rows:
        if row[KEY] in seen:
            continue
        seen.add(row[KEY])
        records.append({name: convert_value(kind, row[name]) for name, kind in COLUMNS})
    return records, len(rows) - len(records)


def split_thirds(records):
    """Shuffle with a fixed seed and cut into three equal parts:
    PostgreSQL only, MongoDB only, and both."""
    shuffled = records[:]
    random.Random(SPLIT_SEED).shuffle(shuffled)
    a, b = len(shuffled) // 3, 2 * len(shuffled) // 3
    return shuffled[:a], shuffled[a:b], shuffled[b:]


def initialize_dbs():
    records, duplicates = read_csv()
    pg_only, mongo_only, both = split_thirds(records)
    loaded_at = now_utc()

    def with_meta(record, replicated):
        return {**record, "replicated": replicated, "version": 1, "updated_at": loaded_at}

    create_schemas(drop=True)
    pg_rows = [with_meta(r, False) for r in pg_only] + [with_meta(r, True) for r in both]
    mongo_docs = [with_meta(r, False) for r in mongo_only] + [with_meta(r, True) for r in both]

    with pg_conn.cursor() as cur:
        copy_sql = sql.SQL("COPY transactions ({}) FROM STDIN").format(
            sql.SQL(", ").join(sql.Identifier(c) for c in PG_COLUMNS))
        with cur.copy(copy_sql) as copy:
            for row in pg_rows:
                copy.write_row(record_values(row))
    mongo_collection.insert_many(mongo_docs)

    print(f"Read {len(records) + duplicates} CSV rows, skipped {duplicates} exact duplicates.")
    print(f"PostgreSQL only: {len(pg_only)} | MongoDB only: {len(mongo_only)} | both: {len(both)}")


# ---------------------------------------------------------------------------
# Reading records (both databases return the same record shape)
# ---------------------------------------------------------------------------

PG_COLUMNS = [pg_col(name) for name in FIELDS] + META


def record_values(record):
    return [record[name] for name in FIELDS] + [record[m] for m in META]


def from_pg(row):
    record = {}
    for name in FIELDS:
        value = row[pg_col(name)]
        if isinstance(value, Decimal):
            value = float(value)
        elif isinstance(value, date):
            value = value.isoformat()
        elif isinstance(value, time):
            value = value.strftime("%H:%M:%S")
        record[name] = value
    for m in META:
        record[m] = row[m]
    return record


def from_mongo(doc):
    record = dict(doc)
    record.pop("_id", None)
    return record


def get_record(db, tid):
    if db == POSTGRES:
        row = pg_conn.execute("SELECT * FROM transactions WHERE transaction_id = %s", [tid]).fetchone()
        return from_pg(row) if row else None
    doc = mongo_collection.find_one({KEY: tid})
    return from_mongo(doc) if doc else None


def stamp(record):
    """Ordering used to decide which copy of a record is newer."""
    return (record["version"], record["updated_at"])


def same_copy(a, b):
    return all(a[name] == b[name] for name in FIELDS) and stamp(a) == stamp(b)


# ---------------------------------------------------------------------------
# Searching
# ---------------------------------------------------------------------------

NUMBER_PATTERN = re.compile(r"^(<=|>=|!=|<|>|=)?\s*(-?\d+(?:\.\d+)?)$")
MONGO_OPS = {"=": "$eq", "!=": "$ne", "<": "$lt", "<=": "$lte", ">": "$gt", ">=": "$gte"}


def parse_criteria(field, raw):
    """Returns (kind, operator, value). Empty input searches for missing values.
    Numbers accept an optional comparison: 5, >100, <=2.5, !=0.
    Text, dates and times use a case-insensitive partial match."""
    raw = raw.strip()
    if raw == "":
        return ("missing", None, None)
    if FIELD_TYPES[field] in ("int", "num"):
        match = NUMBER_PATTERN.match(raw)
        if not match:
            raise ValueError("Write a number, optionally with <, <=, >, >=, = or != in front.")
        return ("number", match.group(1) or "=", float(match.group(2)))
    return ("text", None, raw)


def pg_find(field=None, criteria=None):
    if field is None:
        where, params = sql.SQL("TRUE"), []
    else:
        column = sql.Identifier(pg_col(field))
        kind, op, value = criteria
        if kind == "missing":
            where, params = sql.SQL("{} IS NULL").format(column), []
        elif kind == "text":
            escaped = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            where, params = sql.SQL("{}::text ILIKE %s").format(column), [f"%{escaped}%"]
        else:
            pg_op = "<>" if op == "!=" else op
            where, params = sql.SQL("{} " + pg_op + " %s").format(column), [value]
    query = sql.SQL("SELECT * FROM transactions WHERE {} ORDER BY transaction_id").format(where)
    return [from_pg(row) for row in pg_conn.execute(query, params)]


def mongo_find(field=None, criteria=None):
    if field is None:
        query = {}
    else:
        kind, op, value = criteria
        if kind == "missing":
            query = {field: None}
        elif kind == "text":
            query = {field: {"$regex": re.escape(value), "$options": "i"}}
        else:
            query = {field: {MONGO_OPS[op]: value}}
    return [from_mongo(doc) for doc in mongo_collection.find(query, {"_id": 0}).sort(KEY, 1)]


def location(record, db):
    return "Both" if record["replicated"] else DB_LABEL[db]


def search(scope, field=None, criteria=None):
    """Returns a list of (record, location) pairs.
    scope is POSTGRES, MONGODB or "all" (both databases combined)."""
    if scope == POSTGRES:
        return [(r, location(r, POSTGRES)) for r in pg_find(field, criteria)]
    if scope == MONGODB:
        return [(r, location(r, MONGODB)) for r in mongo_find(field, criteria)]

    pg_hits = {r[KEY]: r for r in pg_find(field, criteria)}
    mongo_hits = {r[KEY]: r for r in mongo_find(field, criteria)}
    results = []
    for tid in sorted(pg_hits.keys() | mongo_hits.keys()):
        pg_rec, mongo_rec = pg_hits.get(tid), mongo_hits.get(tid)
        if pg_rec and mongo_rec:
            newest = max(pg_rec, mongo_rec, key=stamp)
            results.append((newest, "Both" if same_copy(pg_rec, mongo_rec) else "Both (out of sync)"))
        elif pg_rec:
            results.append((pg_rec, location(pg_rec, POSTGRES)))
        else:
            results.append((mongo_rec, location(mongo_rec, MONGODB)))
    return results


# ---------------------------------------------------------------------------
# Modifying data
# ---------------------------------------------------------------------------

def log_pg(tid, operation, payload, version, updated_at):
    pg_conn.execute(
        """INSERT INTO replication_log (transaction_id, operation, payload, version, updated_at, origin)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        [tid, operation, Jsonb(payload) if payload else None, version, updated_at, POSTGRES])


def log_mongo(tid, operation, payload, version, updated_at):
    mongo_log.insert_one({
        "transaction_id": tid, "operation": operation, "payload": payload,
        "version": version, "updated_at": updated_at, "origin": MONGODB,
        "status": "pending", "created_at": now_utc(), "applied_at": None,
    })


def to_payload(record):
    return {**record, "updated_at": record["updated_at"].isoformat()}


def from_payload(payload):
    return {**payload, "updated_at": datetime.fromisoformat(payload["updated_at"])}


def update_pg(tid, changes):
    """Change fields of one record. The change and its replication log entry
    are written in the same PostgreSQL transaction."""
    sets = sql.SQL(", ").join(
        sql.SQL("{} = %s").format(sql.Identifier(pg_col(field))) for field in changes)
    query = sql.SQL("""UPDATE transactions SET {}, version = version + 1, updated_at = %s
                       WHERE transaction_id = %s RETURNING *""").format(sets)
    with pg_conn.transaction():
        row = pg_conn.execute(query, [*changes.values(), now_utc(), tid]).fetchone()
        if row is None:
            return None
        record = from_pg(row)
        if record["replicated"]:
            log_pg(tid, "update", to_payload(record), record["version"], record["updated_at"])
    return record


def update_mongo(tid, changes):
    doc = mongo_collection.find_one_and_update(
        {KEY: tid},
        {"$set": {**changes, "updated_at": now_utc()}, "$inc": {"version": 1}},
        projection={"_id": 0},
        return_document=ReturnDocument.AFTER,
    )
    if doc is None:
        return None
    record = from_mongo(doc)
    if record["replicated"]:
        log_mongo(tid, "update", to_payload(record), record["version"], record["updated_at"])
    return record


def delete_pg(tid):
    with pg_conn.transaction():
        row = pg_conn.execute(
            "DELETE FROM transactions WHERE transaction_id = %s RETURNING replicated, version",
            [tid]).fetchone()
        if row and row["replicated"]:
            log_pg(tid, "delete", None, row["version"] + 1, now_utc())
    return row is not None


def delete_mongo(tid):
    doc = mongo_collection.find_one_and_delete({KEY: tid})
    if doc and doc["replicated"]:
        log_mongo(tid, "delete", None, doc["version"] + 1, now_utc())
    return doc is not None


def update_record(db, tid, changes):
    return update_pg(tid, changes) if db == POSTGRES else update_mongo(tid, changes)


def delete_record(db, tid):
    return delete_pg(tid) if db == POSTGRES else delete_mongo(tid)


# ---------------------------------------------------------------------------
# Replication
#
# Protocol: asynchronous, log-based, multi-master replication with
# last-writer-wins conflict resolution.
#
# 1. A write goes to the database the user chose. If the record is one of the
#    replicated records, the write also appends an entry (the full new record,
#    its version and its timestamp) to that database's own replication log.
#    In PostgreSQL the write and the log entry are one transaction.
# 2. The replicator reads the pending entries of both logs in time order and
#    applies each one to the other database, but only if the entry is newer
#    than the copy already there, compared by (version, updated_at).
#    An older entry is marked "superseded" and is not applied. This makes
#    applying an entry idempotent and resolves conflicts: when both copies
#    were changed during an outage, the most recent change wins in both.
# 3. Applied entries are written straight into the target table, not through
#    update_pg/update_mongo, so they do not create new log entries.
# 4. If the other database cannot be reached, entries stay "pending" and are
#    retried on the next run.
# 5. The consistency check (anti-entropy) compares every replicated pair and
#    repairs any difference the log missed by copying the newer version.
# ---------------------------------------------------------------------------

def upsert_raw(db, record):
    """Write a full record into a database without logging it."""
    if db == POSTGRES:
        query = sql.SQL("INSERT INTO transactions ({}) VALUES ({}) ON CONFLICT (transaction_id) DO UPDATE SET {}").format(
            sql.SQL(", ").join(sql.Identifier(c) for c in PG_COLUMNS),
            sql.SQL(", ").join([sql.Placeholder()] * len(PG_COLUMNS)),
            sql.SQL(", ").join(sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(c))
                               for c in PG_COLUMNS if c != "transaction_id"))
        pg_conn.execute(query, record_values(record))
    else:
        mongo_collection.replace_one({KEY: record[KEY]}, record, upsert=True)


def delete_raw(db, tid):
    if db == POSTGRES:
        pg_conn.execute("DELETE FROM transactions WHERE transaction_id = %s", [tid])
    else:
        mongo_collection.delete_one({KEY: tid})


def newer_delete_logged(db, tid, incoming):
    """True if the database itself deleted this record at least as recently as
    the incoming change (its delete log entry acts as a tombstone)."""
    if db == POSTGRES:
        entry = pg_conn.execute(
            """SELECT version, updated_at FROM replication_log
               WHERE transaction_id = %s AND operation = 'delete'
               ORDER BY version DESC, updated_at DESC LIMIT 1""", [tid]).fetchone()
    else:
        entry = mongo_log.find_one({"transaction_id": tid, "operation": "delete"},
                                   sort=[("version", -1), ("updated_at", -1)])
    return entry is not None and stamp(entry) >= incoming


def apply_entry(target, entry):
    tid = entry["transaction_id"]
    incoming = stamp(entry)
    current = get_record(target, tid)
    if current is not None and stamp(current) >= incoming:
        return "superseded"
    if entry["operation"] == "delete":
        if current is not None:
            delete_raw(target, tid)
        return "applied"
    if current is None and newer_delete_logged(target, tid, incoming):
        return "superseded"
    upsert_raw(target, from_payload(entry["payload"]))
    return "applied"


def mark_entry(origin, entry, status):
    if origin == POSTGRES:
        pg_conn.execute("UPDATE replication_log SET status = %s, applied_at = now() WHERE id = %s",
                        [status, entry["id"]])
    else:
        mongo_log.update_one({"_id": entry["_id"]},
                             {"$set": {"status": status, "applied_at": now_utc()}})


def pending_entries():
    entries = [(POSTGRES, row) for row in pg_conn.execute(
        "SELECT * FROM replication_log WHERE status = 'pending' ORDER BY id")]
    entries += [(MONGODB, doc) for doc in mongo_log.find({"status": "pending"}).sort("_id", 1)]
    entries.sort(key=lambda item: item[1]["created_at"])
    return entries


def run_replication():
    """Apply all pending log entries to the other database.
    Returns how many entries were applied, superseded or failed."""
    result = {"applied": 0, "superseded": 0, "failed": 0}
    if replication_paused:
        return result
    for origin, entry in pending_entries():
        target = MONGODB if origin == POSTGRES else POSTGRES
        try:
            status = apply_entry(target, entry)
            mark_entry(origin, entry, status)
            result[status] += 1
        except (psycopg.Error, pymongo.errors.PyMongoError) as exc:
            print(f"  Could not replicate {entry['transaction_id']} to {DB_LABEL[target]}: {exc}")
            result["failed"] += 1
    return result


def consistency_check(repair=True):
    """Anti-entropy: compare both copies of every replicated record."""
    pg_copies = {r[KEY]: r for r in pg_find() if r["replicated"]}
    mongo_copies = {d[KEY]: from_mongo(d) for d in mongo_collection.find({"replicated": True}, {"_id": 0})}
    waiting = {entry["transaction_id"] for _, entry in pending_entries()}

    divergent = [tid for tid in pg_copies.keys() & mongo_copies.keys()
                 if not same_copy(pg_copies[tid], mongo_copies[tid]) and tid not in waiting]
    only_pg = [tid for tid in pg_copies.keys() - mongo_copies.keys() if tid not in waiting]
    only_mongo = [tid for tid in mongo_copies.keys() - pg_copies.keys() if tid not in waiting]

    if repair:
        for tid in divergent:
            if stamp(pg_copies[tid]) >= stamp(mongo_copies[tid]):
                upsert_raw(MONGODB, pg_copies[tid])
            else:
                upsert_raw(POSTGRES, mongo_copies[tid])
        # A one-sided replicated record means a newer update beat a delete:
        # the surviving copy wins, so it is copied back.
        for tid in only_pg:
            upsert_raw(MONGODB, pg_copies[tid])
        for tid in only_mongo:
            upsert_raw(POSTGRES, mongo_copies[tid])

    return {"checked": len(pg_copies.keys() | mongo_copies.keys()), "divergent": divergent,
            "only_pg": only_pg, "only_mongo": only_mongo, "waiting": len(waiting)}


# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------

def statistics():
    pg = pg_conn.execute(
        "SELECT count(*) AS total, count(*) FILTER (WHERE replicated) AS shared FROM transactions").fetchone()
    mongo_total = mongo_collection.count_documents({})
    mongo_shared = mongo_collection.count_documents({"replicated": True})
    pg_pending = pg_conn.execute(
        "SELECT count(*) AS n FROM replication_log WHERE status = 'pending'").fetchone()["n"]
    mongo_pending = mongo_log.count_documents({"status": "pending"})
    return {
        "pg_total": pg["total"], "pg_only": pg["total"] - pg["shared"],
        "mongo_total": mongo_total, "mongo_only": mongo_total - mongo_shared,
        "both": pg["shared"], "mongo_shared": mongo_shared,
        "all": pg["total"] + mongo_total - pg["shared"],
        "pending": pg_pending + mongo_pending,
    }


# ---------------------------------------------------------------------------
# Text front end
# ---------------------------------------------------------------------------

def ask(prompt):
    return input(prompt).strip()


def short(value, width):
    text = "" if value is None else str(value)
    return text if len(text) <= width else text[: width - 1] + "~"


def print_table(rows):
    header = (f"{'Transaction':<11} {'Date':<10} {'Customer':<16} {'Product':<20} "
              f"{'Qty':>3} {'Sales':>9} {'City':<13} {'Stored in':<19} {'v':>2}")
    print(header)
    print("-" * len(header))
    for record, where in rows:
        print(f"{short(record[KEY], 11):<11} {short(record['Order_Date'], 10):<10} "
              f"{short(record['Customer_Name'], 16):<16} {short(record['Product_Name'], 20):<20} "
              f"{short(record['Quantity'], 3):>3} {short(record['Sales_Amount'], 9):>9} "
              f"{short(record['City'], 13):<13} {where:<19} {record['version']:>2}")


def show_results(results):
    total = len(results)
    if total == 0:
        print("No matching transactions.")
        return
    print(f"\n{total} matching transaction(s).")
    for start in range(0, total, PAGE_SIZE):
        print_table(results[start:start + PAGE_SIZE])
        shown = min(start + PAGE_SIZE, total)
        if shown >= total:
            break
        if ask(f"Showing {shown} of {total}. Enter = next page, q = back to menu: ").lower() == "q":
            break


def choose_field(fields, allow_all):
    print("")
    for i in range(0, len(fields), 3):
        print("".join(f"{n:>3}) {fields[n - 1]:<24}" for n in range(i + 1, min(i + 4, len(fields) + 1))))
    if allow_all:
        print("  0) No filter: list every transaction")
    while True:
        choice = ask("Field number: ")
        if allow_all and choice == "0":
            return None
        if choice.isdigit() and 1 <= int(choice) <= len(fields):
            return fields[int(choice) - 1]
        print("Not a valid field number.")


def search_menu(scope):
    field = choose_field(FIELDS, allow_all=True)
    criteria = None
    if field:
        if FIELD_TYPES[field] in ("int", "num"):
            hint = "Value (e.g. 5, >100, <=2.5; empty = missing values): "
        else:
            hint = "Text to find (partial, case-insensitive; empty = missing values): "
        while True:
            try:
                criteria = parse_criteria(field, ask(hint))
                break
            except ValueError as exc:
                print(exc)
    show_results(search(scope, field, criteria))


def view_menu():
    tid = ask("Transaction_ID: ").upper()
    pg_rec, mongo_rec = get_record(POSTGRES, tid), get_record(MONGODB, tid)
    if not pg_rec and not mongo_rec:
        print("No transaction with that ID in either database.")
        return
    print(f"\n{'Field':<22} {'PostgreSQL':<28} {'MongoDB':<28}")
    print("-" * 80)
    for name in FIELDS + META:
        left = "(not stored)" if pg_rec is None else pg_rec[name]
        right = "(not stored)" if mongo_rec is None else mongo_rec[name]
        if name == "updated_at":
            left = left if pg_rec is None else left.strftime("%Y-%m-%d %H:%M:%S")
            right = right if mongo_rec is None else right.strftime("%Y-%m-%d %H:%M:%S")
        differs = pg_rec and mongo_rec and left != right
        print(f"{name:<22} {short(left, 28):<28} {short(right, 28):<28}{'  <- differs' if differs else ''}")


def choose_copy(tid, action):
    """Pick which database to write to. Either copy of a replicated record
    can be written; replication brings the other copy up to date."""
    in_pg, in_mongo = get_record(POSTGRES, tid) is not None, get_record(MONGODB, tid) is not None
    if not in_pg and not in_mongo:
        print("No transaction with that ID in either database.")
        return None
    if in_pg and not in_mongo:
        print("This transaction is stored in PostgreSQL only.")
        return POSTGRES
    if in_mongo and not in_pg:
        print("This transaction is stored in MongoDB only.")
        return MONGODB
    print(f"This transaction is stored in both databases. Which copy do you want to {action}?")
    print("1) PostgreSQL")
    print("2) MongoDB")
    choice = ask("Choice: ")
    return {"1": POSTGRES, "2": MONGODB}.get(choice)


def report_replication(record_replicated):
    if not record_replicated:
        return
    if replication_paused:
        print(f"Replication is paused: the change is queued in the replication log "
              f"({statistics()['pending']} pending).")
        return
    result = run_replication()
    print(f"Replicated to the other database: {result['applied']} applied, "
          f"{result['superseded']} superseded, {result['failed']} failed.")


def modify_menu():
    tid = ask("Transaction_ID to modify: ").upper()
    db = choose_copy(tid, "modify")
    if db is None:
        return
    record = get_record(db, tid)
    field = choose_field(EDITABLE_FIELDS, allow_all=False)
    print(f"Current value of {field}: {record[field]}")
    while True:
        try:
            value = convert_value(FIELD_TYPES[field], ask("New value (empty = clear the value): "))
            break
        except ValueError:
            examples = {"int": "a whole number", "num": "a number", "date": "YYYY-MM-DD", "time": "HH:MM:SS"}
            print(f"Please write {examples[FIELD_TYPES[field]]}.")
    updated = update_record(db, tid, {field: value})
    if updated is None:
        print("The transaction no longer exists.")
        return
    print(f"Saved in {DB_LABEL[db]}: {field} = {value} (version {updated['version']}).")
    report_replication(updated["replicated"])


def delete_menu():
    tid = ask("Transaction_ID to delete: ").upper()
    db = choose_copy(tid, "delete")
    if db is None:
        return
    replicated = get_record(db, tid)["replicated"]
    if ask(f"Delete {tid} from {DB_LABEL[db]}? (y/n): ").lower() != "y":
        return
    if delete_record(db, tid):
        print(f"Deleted from {DB_LABEL[db]}.")
        report_replication(replicated)


def replication_menu():
    global replication_paused
    while True:
        stats = statistics()
        state = "PAUSED (simulated outage)" if replication_paused else "running"
        print(f"\nReplication is {state}. Pending log entries: {stats['pending']}")
        print("1) Run replication now")
        print("2) Pause replication" if not replication_paused else "2) Resume replication")
        print("3) Show the last 10 replication log entries")
        print("4) Consistency check and repair (anti-entropy)")
        print("0) Back")
        choice = ask("Choice: ")
        if choice == "1":
            if replication_paused:
                print("Replication is paused. Resume it first.")
            else:
                result = run_replication()
                print(f"{result['applied']} applied, {result['superseded']} superseded, {result['failed']} failed.")
        elif choice == "2":
            replication_paused = not replication_paused
            if not replication_paused:
                result = run_replication()
                print(f"Resumed. {result['applied']} applied, {result['superseded']} superseded, "
                      f"{result['failed']} failed.")
        elif choice == "3":
            show_log()
        elif choice == "4":
            if replication_paused:
                print("Replication is paused. Resume it first.")
                continue
            report = consistency_check(repair=True)
            print(f"Checked {report['checked']} replicated transactions. "
                  f"Repaired {len(report['divergent'])} out-of-sync pair(s) and "
                  f"{len(report['only_pg']) + len(report['only_mongo'])} missing copies.")
        elif choice == "0":
            return


def show_log():
    entries = [(POSTGRES, row) for row in pg_conn.execute(
        "SELECT * FROM replication_log ORDER BY id DESC LIMIT 10")]
    entries += [(MONGODB, doc) for doc in mongo_log.find().sort("_id", -1).limit(10)]
    entries.sort(key=lambda item: item[1]["created_at"], reverse=True)
    if not entries:
        print("The replication log is empty.")
        return
    print(f"{'Time (UTC)':<20} {'From':<11} {'Transaction':<11} {'Op':<7} {'v':>3} Status")
    for origin, entry in entries[:10]:
        print(f"{entry['created_at'].strftime('%Y-%m-%d %H:%M:%S'):<20} {DB_LABEL[origin]:<11} "
              f"{entry['transaction_id']:<11} {entry['operation']:<7} {entry['version']:>3} {entry['status']}")


def stats_menu():
    s = statistics()
    print(f"\nPostgreSQL: {s['pg_total']} transactions ({s['pg_only']} only here, {s['both']} shared)")
    print(f"MongoDB:    {s['mongo_total']} transactions ({s['mongo_only']} only here, {s['mongo_shared']} shared)")
    print(f"All data:   {s['all']} unique transactions")
    print(f"Pending replication log entries: {s['pending']}")


def reinitialize_menu():
    if ask("This deletes everything in both databases and reloads the CSV. Type YES to continue: ") == "YES":
        initialize_dbs()


def main_menu():
    print("")
    print("=== Sales transactions: PostgreSQL + MongoDB ===")
    print("1) Search all data (both databases combined)")
    print("2) Search PostgreSQL only")
    print("3) Search MongoDB only")
    print("4) View one transaction (both copies side by side)")
    print("5) Modify a transaction")
    print("6) Delete a transaction")
    print("7) Replication (status, pause/resume, log, consistency check)")
    print("8) Database statistics")
    print("9) Reload the CSV into both databases")
    print("0) Quit")


def main():
    sys.stdout.reconfigure(errors="replace")
    # utf-8-sig drops the byte-order mark PowerShell puts on piped input
    sys.stdin.reconfigure(encoding="utf-8-sig", errors="replace")
    try:
        connect()
    except Exception as exc:
        print(f"Could not connect to the databases: {exc}")
        sys.exit(1)
    create_schemas()
    if statistics()["all"] == 0:
        print("The databases are empty. Loading the CSV...")
        initialize_dbs()

    actions = {
        "1": lambda: search_menu("all"), "2": lambda: search_menu(POSTGRES),
        "3": lambda: search_menu(MONGODB), "4": view_menu, "5": modify_menu,
        "6": delete_menu, "7": replication_menu, "8": stats_menu, "9": reinitialize_menu,
    }
    while True:
        main_menu()
        choice = ask("What would you like to do? ")
        if choice == "0":
            return
        action = actions.get(choice)
        if action:
            action()
        else:
            print("Not a valid option.")


if __name__ == "__main__":
    try:
        main()
    except (KeyboardInterrupt, EOFError):
        print("\nBye.")
