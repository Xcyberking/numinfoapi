"""
AllIndiaDB Bucket API  v5.1.0  (Render optimised)

Read-only multi-source lookup API over a Hugging Face S3 bucket:
  * SQLite databases  (676 GB / 769 GB)  -> direct 4 KB page range reads via B-tree walks
  * Parquet indexes   (15 GB-25 GB each) -> footer metadata + row-group pruning

What changed vs 4.0.0 (speed only, same routes / same response shape):
  1. ONE shared boto3 client per process. v4 built a new client on every request
     (client creation + TLS handshake ~ 200-900 ms each time).
  2. Batched + coalesced page reads: several 4 KB pages are fetched in a single
     ranged GET, and B-tree levels are fetched in parallel.
  3. Row lookups resolve level-by-level in parallel (all rowids at once) instead
     of one sequential root->leaf walk per rowid.
  4. Parquet row-group pruning from column statistics. Only the row groups whose
     [min,max] can contain the value are downloaded (usually 1 of ~300, per file)
     and whole files are pre-filtered by their global key range.
  5. TTL result cache (identical query = few ms), bigger page cache.
  6. gzip response compression, orjson serialisation, pre-warmed caches at boot,
     background keepalive to keep the S3 connection pool hot.
"""

import os
import re
import json
import gzip
import time
import threading
import struct
import asyncio
import random
import concurrent.futures
from collections import OrderedDict, defaultdict
from datetime import datetime, timezone

try:                                    # local runs read .env, Render uses real env vars
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, Header, HTTPException, Response, Request
from fastapi.responses import HTMLResponse, JSONResponse
from starlette.middleware.gzip import GZipMiddleware

try:                                    # orjson is optional, plain json still works
    import orjson
    from fastapi.responses import ORJSONResponse as _DefaultResponse
except Exception:                       # pragma: no cover
    _DefaultResponse = JSONResponse

import logging
logger = logging.getLogger("allindiadb.lookup")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


# ────────────────────────────── CONFIG ──────────────────────────────
def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


ENDPOINT_URL = os.getenv("HF_S3_ENDPOINT", "https://anandsinghsarkar.s3.hf.co")
BUCKET_NAME = os.getenv("HF_BUCKET_NAME", "allindiadb")
ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
API_KEY = os.getenv("API_KEY")

SQLITE_DATABASES = {
    "users_data.db": {
        "object_key": os.getenv("HF_OBJECT_USERS", "users_data.db"),
        "table": os.getenv("HF_TABLE_USERS", "users"),
        "mobile_index": os.getenv("HF_IDX_MOBILE_USERS", "idx_mobile"),
        "id_index": os.getenv("HF_IDX_ID_USERS", "idx_id"),
    },
    "users1_data.db": {
        "object_key": os.getenv("HF_OBJECT_USERS1", "users1_data.db"),
        "table": os.getenv("HF_TABLE_USERS1", "users"),
        "mobile_index": os.getenv("HF_IDX_MOBILE_USERS1", "idx_mobile"),
        "id_index": os.getenv("HF_IDX_ID_USERS1", "idx_id"),
    },
}

# `match_columns` = the exact columns that carry the key. v4 matched by a generic
# name list, fell back to "every string column" and therefore decompressed all
# 11 columns of a row group on every probe. Explicit is far faster.
PARQUET_DATASETS = {
    "idx_aadhar": {
        "keys": [
            "idx_aadhar.0.parquet", "idx_aadhar.1.parquet", "idx_aadhar.2.parquet",
            "idx_aadhar.3.parquet", "idx_aadhar.4.parquet", "idx_aadhar.5.parquet",
            "idx_aadhar.6.parquet",
        ],
        "match_columns": ["aadharNumber"],
        "range_column": "aadharNumber",
        "search_columns": ["aadhar", "aadhaar", "aadhar_number", "aadhaar_number", "uid", "uidai", "id"],
    },
    "idx_phone": {
        "keys": [
            "idx_phone.0.parquet", "idx_phone.1.parquet", "idx_phone.2.parquet",
            "idx_phone.3.parquet", "idx_phone.4.parquet", "idx_phone.5.parquet",
            "idx_phone.6.parquet",
        ],
        "match_columns": ["phoneNumber", "otherNumber"],
        "range_column": "phoneNumber",
        "search_columns": ["phone", "mobile", "mobile_number", "phone_number", "number", "contact", "id"],
    },
    "userdata_email": {
        "keys": ["userdata.email.parquet"],
        "match_columns": ["Email"],
        "range_column": "Email",
        "search_columns": ["email", "email_address", "mail", "email_id", "id"],
    },
}

OBJECT_KEY = os.getenv("HF_OBJECT_KEY", SQLITE_DATABASES["users_data.db"]["object_key"])

ALT_FIELD_NAMES = ("alternate", "alt_number", "alternate_number", "alt_mobile", "alt")
ID_FIELD_NAMES = ("id", "aadhar", "aadhaar", "id_number", "aadhar_number", "aadhaar_number", "uid", "uidai", "uid_number")
ID_COLUMN_CANDIDATES = {"id", "aadhar", "aadhaar", "id_number", "aadhar_number", "aadhaar_number", "uid", "uidai"}
PHONE_FIELD_NAMES = ("mobile", "mobile_number", "phone", "phone_number", "number", "contact", "test_number")

MAX_RESOLVE_DEPTH = _env_int("MAX_RESOLVE_DEPTH", 3)
MAX_INDEX_PAGES = _env_int("MAX_INDEX_PAGES", 25)
PREFETCH_LIMIT = _env_int("PREFETCH_PAGES", 16)
PREFETCH_ENABLED = _env_bool("PREFETCH_ENABLED", True)
SQLITE_BUDGET_SECONDS = _env_float("SQLITE_BUDGET_SECONDS", 30.0)
MAX_ROWS_PER_LOOKUP = _env_int("MAX_ROWS_PER_LOOKUP", 200)
# hard ceilings for chained resolution (alt-number -> alt-number) so one request
# can never fan out into hundreds of lookups
MAX_ALT_NODES = _env_int("MAX_ALT_NODES", 12)
MAX_TOTAL_ROWS = _env_int("MAX_TOTAL_ROWS", 400)
MAX_ROWIDS_PER_LOOKUP = _env_int("MAX_ROWIDS_PER_LOOKUP", 120)
ID_ALT_ROWS = _env_int("ID_ALT_ROWS", 3)
ID_ALT_NODES = _env_int("ID_ALT_NODES", 2)
TASK_THREADS = _env_int("TASK_THREADS", 12)

PAGE_SIZE = 4096
# how many parallel page GETs / B-tree branches we allow
LOOKUP_WORKERS = _env_int("PARALLEL_PAGE_WORKERS", 24)
IO_THREADS = _env_int("IO_THREADS", 32)
# pages kept in RAM (1 page = 4 KB) -> 20000 pages ≈ 80 MB
PAGE_CACHE_LIMIT = _env_int("PAGE_CACHE_LIMIT", 20000)
PAGE_CACHE_TTL = _env_int("PAGE_CACHE_TTL", 900)
# contiguous pages fetched in a single GET (reduces round trips)
PAGE_BATCH_MAX = _env_int("PAGE_BATCH_MAX", 32)
PAGE_COALESCE_GAP = _env_int("PAGE_COALESCE_GAP", 4)

DB_CONTEXT_CACHE_TTL = _env_int("DB_CONTEXT_CACHE_TTL", 900)
PARQUET_META_CACHE_TTL = _env_int("PARQUET_META_CACHE_TTL", 1800)
PARQUET_META_CACHE_LIMIT = _env_int("PARQUET_META_CACHE_LIMIT", 64)
PARQUET_WORKERS = _env_int("PARQUET_WORKERS", 6)
PARQUET_MAX_ROW_GROUPS = _env_int("PARQUET_MAX_ROW_GROUPS", 4)
PARQUET_SCAN_UNINDEXED = _env_bool("PARQUET_SCAN_UNINDEXED", False)
PARQUET_BUDGET_SECONDS = _env_float("PARQUET_BUDGET_SECONDS", 35.0)
# Hard wall-clock cap for /db/lookup-all — whatever is done by then is returned
# (partial results + a "timeout" entry for the slow sources). Keeps the endpoint
# from ever hanging on a cold 15-25 GB parquet scan.
LOOKUP_ALL_BUDGET_SECONDS = _env_float("LOOKUP_ALL_BUDGET_SECONDS", 40.0)
# How much of a worker's budget the *graph expansion* (alt-chain / full resolve)
# may eat. Primary records are cheap and must always come back, so expansion is
# capped well below the worker deadline — otherwise a wide graph starves the
# response and the caller gets an empty timeout instead of real rows.
UNIVERSAL_EXPAND_SECONDS = _env_float("UNIVERSAL_EXPAND_SECONDS", 12.0)

# ── v5.1: unified number/alt, aadhar-all, pincode & village lookup ──
# Aadhar lookups must return *every* record that matches: the old 120-rowid /
# 200-row ceilings silently cut families short, so this route gets its own,
# much higher caps (still bounded, so one request can never run away).
MAX_AADHAR_ROWIDS = _env_int("MAX_AADHAR_ROWIDS", 2000)
MAX_AADHAR_ROWS = _env_int("MAX_AADHAR_ROWS", 2000)
MAX_AADHAR_INDEX_PAGES = _env_int("MAX_AADHAR_INDEX_PAGES", 300)
AADHAR_BUDGET_SECONDS = _env_float("AADHAR_BUDGET_SECONDS", 60.0)
MAX_AADHAR_NUMBER_LOOKUPS = _env_int("MAX_AADHAR_NUMBER_LOOKUPS", 50)
MAX_AADHAR_PHONE_PARQUET_LOOKUPS = _env_int("MAX_AADHAR_PHONE_PARQUET_LOOKUPS", 10)

# "all data" graph: number -> alt -> aadhar -> email (and back), capped by nodes/rows
GRAPH_MAX_NODES = _env_int("GRAPH_MAX_NODES", 24)
GRAPH_MAX_ROWS = _env_int("GRAPH_MAX_ROWS", 800)
GRAPH_MAX_DEPTH = _env_int("GRAPH_MAX_DEPTH", 3)
GRAPH_BUDGET_SECONDS = _env_float("GRAPH_BUDGET_SECONDS", 25.0)

PINCODE_DATASETS = tuple(x.strip() for x in os.getenv(
    "PINCODE_DATASETS", "idx_phone,idx_aadhar").split(",") if x.strip())
PINCODE_ROW_LIMIT = _env_int("PINCODE_ROW_LIMIT", 100)
PINCODE_MAX_ROW_GROUPS = _env_int("PINCODE_MAX_ROW_GROUPS", 8)
PINCODE_BUDGET_SECONDS = _env_float("PINCODE_BUDGET_SECONDS", 45.0)

VILLAGE_DATASETS = tuple(x.strip() for x in os.getenv(
    "VILLAGE_DATASETS", "idx_phone,idx_aadhar").split(",") if x.strip())
VILLAGE_ROW_LIMIT = _env_int("VILLAGE_ROW_LIMIT", 100)
VILLAGE_MAX_ROW_GROUPS = _env_int("VILLAGE_MAX_ROW_GROUPS", 12)
# address column is ~40 MB per row group, so only a few of those per request
VILLAGE_ADDRESS_ROW_GROUPS = _env_int("VILLAGE_ADDRESS_ROW_GROUPS", 1)
VILLAGE_BUDGET_SECONDS = _env_float("VILLAGE_BUDGET_SECONDS", 45.0)

PARQUET_MAX_BYTES = _env_int("PARQUET_MAX_BYTES", 96 * 1024 * 1024)
PARQUET_COLUMNS = os.getenv("PARQUET_COLUMNS", "all").strip().lower()

RESULT_CACHE_TTL = _env_int("RESPONSE_CACHE_TTL", 300)
RESULT_CACHE_LIMIT = _env_int("RESPONSE_CACHE_LIMIT", 4096)

KEEPALIVE_INTERVAL = _env_int("KEEPALIVE_INTERVAL_SECONDS", 240)
PREWARM_ON_START = _env_bool("PREWARM_ON_START", True)


# ─────────────────────────── S3 CLIENT ───────────────────────────
_S3_CLIENT = None
_S3_CLIENT_LOCK = threading.Lock()


def s3_client():
    """One long-lived client per worker process.

    v4 called this per request: every call built a new botocore session, resolver
    and connection pool (measured 0.4-0.9 s on a cold request). Reusing it keeps
    TLS connections alive between page reads.
    """
    global _S3_CLIENT
    if _S3_CLIENT is not None:
        return _S3_CLIENT
    if not ACCESS_KEY or not SECRET_KEY:
        raise HTTPException(status_code=503, detail="Storage credentials are not configured")
    with _S3_CLIENT_LOCK:
        if _S3_CLIENT is None:
            _S3_CLIENT = boto3.client(
                "s3",
                endpoint_url=ENDPOINT_URL,
                aws_access_key_id=ACCESS_KEY,
                aws_secret_access_key=SECRET_KEY,
                config=Config(
                    region_name="us-east-1",
                    s3={"addressing_style": "path"},
                    connect_timeout=_env_float("S3_CONNECT_TIMEOUT", 5),
                    read_timeout=_env_float("S3_READ_TIMEOUT", 30),
                    retries={"max_attempts": 3, "mode": "standard"},
                    max_pool_connections=max(64, LOOKUP_WORKERS * 4),
                    tcp_keepalive=True,
                ),
            )
    return _S3_CLIENT


# The bucket starts resetting connections when one IP opens too many at once, so
# every ranged read goes through a bounded semaphore.
_S3_READ_SEM = threading.BoundedSemaphore(_env_int("S3_MAX_CONCURRENCY", 16))

# dedicated pools: never spawn a pool per request
_IO_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=IO_THREADS,
                                                 thread_name_prefix="io")
_PARQUET_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=PARQUET_WORKERS,
                                                      thread_name_prefix="parquet")
# request-level work (one task per db/dataset/branch) lives in its own pool.
# Submitting those to _IO_POOL made a worker wait for page reads that could never
# start (all IO threads were busy waiting) -> /db/lookup-alt hung until the client
# timed out. Separate pools keep the dependency graph acyclic.
_TASK_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=TASK_THREADS,
                                                   thread_name_prefix="task")
# alt-chain expansion runs *inside* _TASK_POOL workers and then fans out more
# lookups. Submitting those to _TASK_POOL again is the classic self-starvation
# deadlock (worker waits on children that need the worker's own thread) — that is
# what made /db/lookup-alt and /db/lookup-all hang forever. Own pool, no cycles.
ALT_CHAIN_WORKERS = _env_int("ALT_CHAIN_WORKERS", 8)
_ALT_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=ALT_CHAIN_WORKERS,
                                                  thread_name_prefix="alt")
# file-level parquet searches are tasks too: they fan out row-group reads into
# _PARQUET_POOL. Sharing one pool for both deadlocked (every worker waiting on a
# row-group read that had no free thread), so they get their own pool.
_PARQUET_TASK_POOL = concurrent.futures.ThreadPoolExecutor(
    max_workers=_env_int("PARQUET_TASK_THREADS", 8), thread_name_prefix="pq-task")


def require_api_key(value: str | None):
    if not API_KEY:
        raise HTTPException(status_code=503, detail="API_KEY is not configured")
    if not value or value != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


def _new_stats(db_name: str, mode: str) -> dict:
    return {"remote_page_reads": 0, "cache_hits": 0, "db": db_name, "mode": mode,
            "_deadline": time.monotonic() + SQLITE_BUDGET_SECONDS}


def _deadline_hit(stats: dict | None) -> bool:
    if not stats:
        return False
    deadline = stats.get("_deadline")
    if deadline and time.monotonic() > deadline:
        stats["partial"] = True
        return True
    return False


def _remaining_seconds(stats: dict | None, floor: float = 1.0) -> float:
    """Seconds left before this worker's deadline (never below `floor`).

    Each fan-out level must use the *remaining* budget, otherwise every level
    gets a fresh full timeout and the worker blows way past its own deadline.
    """
    if not stats:
        return floor
    deadline = stats.get("_deadline")
    if not deadline:
        return floor
    return max(floor, deadline - time.monotonic())


# ─────────────────────── SQLITE PRIMITIVES ───────────────────────
def _sqlite_varint(data: bytes, offset: int):
    value = 0
    for i in range(9):
        if offset + i >= len(data):
            raise ValueError("Truncated varint")
        byte = data[offset + i]
        if i == 8:
            value = (value << 8) | byte
            return value, offset + 9
        value = (value << 7) | (byte & 0x7F)
        if not byte & 0x80:
            return value, offset + i + 1
    raise ValueError("Invalid varint")


def _sqlite_record(payload: bytes):
    if not payload:
        return []
    header_size, pos = _sqlite_varint(payload, 0)
    if header_size > len(payload):
        raise ValueError("Invalid record header")
    types = []
    while pos < header_size:
        serial, pos = _sqlite_varint(payload, pos)
        types.append(serial)
    values = []
    start = header_size
    for serial in types:
        if serial == 0:
            values.append(None)
        elif 1 <= serial <= 6:
            size = (1, 2, 3, 4, 6, 8)[serial - 1]
            chunk = payload[start:start + size]
            if len(chunk) != size:
                raise ValueError("Truncated integer column")
            values.append(int.from_bytes(chunk, "big", signed=True))
            start += size
        elif serial == 7:
            chunk = payload[start:start + 8]
            if len(chunk) != 8:
                raise ValueError("Truncated float column")
            values.append(struct.unpack(">d", chunk)[0])
            start += 8
        elif serial == 8:
            values.append(0)
        elif serial == 9:
            values.append(1)
        elif serial >= 12:
            size = (serial - 12) // 2
            chunk = payload[start:start + size]
            values.append(chunk.decode("utf-8", "replace") if serial % 2 == 1 else chunk)
            start += size
        else:
            values.append(None)
    return values


def _read_remote_range(client, object_key: str, start: int, length: int, attempts: int = 5) -> bytes:
    """One ranged GET, retried.

    The bucket drops connections under load ("Connection was closed before we
    received a valid response"), which used to fail the whole lookup. Retrying with
    a short backoff keeps a blip from turning into an empty answer.
    """
    last_error = None
    for attempt in range(attempts):
        try:
            with _S3_READ_SEM:
                response = client.get_object(Bucket=BUCKET_NAME, Key=object_key,
                                             Range=f"bytes={start}-{start + length - 1}")
            body = response["Body"]
            chunks = []
            remaining = length
            try:
                while remaining:
                    chunk = body.read(remaining)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    remaining -= len(chunk)
            finally:
                body.close()
            data = b"".join(chunks)
            if len(data) != length:
                raise ValueError(f"Short range read: expected {length}, received {len(data)}")
            return data
        except Exception as exc:  # noqa: BLE001 - retry every transport error
            last_error = exc
            if attempt < attempts - 1:
                # connection resets under load need a real pause, not 150 ms
                time.sleep(min(6.0, 0.4 * (2 ** attempt)) + random.uniform(0, 0.25))
    raise last_error


# ── page cache (bytes accounted, LRU) ──
_PAGE_CACHE: "OrderedDict[tuple[str, int], tuple[float, bytes]]" = OrderedDict()
_PAGE_CACHE_BYTES = 0
_PAGE_CACHE_LOCK = threading.Lock()


def _page_cache_get(object_key: str, page_number: int):
    global _PAGE_CACHE_LOCK
    now = time.monotonic()
    key = (object_key, page_number)
    with _PAGE_CACHE_LOCK:
        cached = _PAGE_CACHE.get(key)
        if cached is None:
            return None
        if now - cached[0] > PAGE_CACHE_TTL:
            _PAGE_CACHE.pop(key, None)
            return None
        _PAGE_CACHE.move_to_end(key)
        return cached[1]


def _page_cache_put(object_key: str, pages: dict, fetched_at: float | None = None):
    global _PAGE_CACHE_BYTES
    if not pages:
        return
    stamp = fetched_at or time.monotonic()
    with _PAGE_CACHE_LOCK:
        for page_number, data in pages.items():
            key = (object_key, page_number)
            old = _PAGE_CACHE.pop(key, None)
            if old:
                _PAGE_CACHE_BYTES -= len(old[1])
            _PAGE_CACHE[key] = (stamp, data)
            _PAGE_CACHE_BYTES += len(data)
        limit_bytes = PAGE_CACHE_LIMIT * PAGE_SIZE
        while _PAGE_CACHE and _PAGE_CACHE_BYTES > limit_bytes:
            _, (_, evicted) = _PAGE_CACHE.popitem(last=False)
            _PAGE_CACHE_BYTES -= len(evicted)


def _fetch_pages(client, object_key: str, page_numbers, stats: dict | None = None) -> dict:
    """Fetch SQLite pages with cache lookups, coalescing and parallel range GETs.

    Contiguous (or near-contiguous) pages go out as one ranged GET, which cuts the
    number of round trips dramatically on a bucket with ~50-300 ms latency.
    """
    wanted = [p for p in dict.fromkeys(page_numbers) if isinstance(p, int) and p >= 1]
    out = {}
    missing = []
    for page_number in wanted:
        cached = _page_cache_get(object_key, page_number)
        if cached is not None:
            out[page_number] = cached
            if stats is not None:
                stats["cache_hits"] = stats.get("cache_hits", 0) + 1
        else:
            missing.append(page_number)
    if not missing:
        return out

    missing.sort()
    groups = []
    current = [missing[0]]
    for page_number in missing[1:]:
        if (page_number - current[-1] <= PAGE_COALESCE_GAP
                and (page_number - current[0] + 1) <= PAGE_BATCH_MAX):
            current.append(page_number)
        else:
            groups.append(current)
            current = [page_number]
    groups.append(current)

    def _fetch_group(group):
        start = (group[0] - 1) * PAGE_SIZE
        length = (group[-1] - group[0] + 1) * PAGE_SIZE
        blob = _read_remote_range(client, object_key, start, length)
        return {p: blob[(p - group[0]) * PAGE_SIZE:(p - group[0] + 1) * PAGE_SIZE] for p in group}

    fetched = {}
    if len(groups) == 1:
        fetched.update(_fetch_group(groups[0]))
    else:
        futures = [_IO_POOL.submit(_fetch_group, group) for group in groups]
        for future in concurrent.futures.as_completed(futures):
            fetched.update(future.result())

    _page_cache_put(object_key, fetched)
    if stats is not None:
        stats["remote_page_reads"] = stats.get("remote_page_reads", 0) + len(groups)
        stats["pages_fetched"] = stats.get("pages_fetched", 0) + len(fetched)
    out.update(fetched)
    return out


_INFLIGHT_PREFETCH = set()
_INFLIGHT_LOCK = threading.Lock()


def _prefetch_pages(client, object_key: str, page_numbers):
    """Warm the page cache with the next B-tree level while the current one is parsed.

    A depth-5 walk costs 5 round trips (~50-300 ms each). The children of the page
    we are looking at are almost always the pages needed one step later, so they
    are fetched in the background right away and are usually already cached by the
    time the walk descends.
    """
    wanted = [p for p in dict.fromkeys(page_numbers) if isinstance(p, int) and p >= 1]
    wanted = [p for p in wanted if _page_cache_get(object_key, p) is None][:PREFETCH_LIMIT]
    if not wanted:
        return
    key = (object_key, tuple(sorted(wanted)))
    with _INFLIGHT_LOCK:
        if key in _INFLIGHT_PREFETCH:
            return
        _INFLIGHT_PREFETCH.add(key)

    def _run():
        try:
            _fetch_pages(client, object_key, wanted)
        except Exception:
            pass
        finally:
            with _INFLIGHT_LOCK:
                _INFLIGHT_PREFETCH.discard(key)

    _IO_POOL.submit(_run)


def _remote_sqlite_page(client, object_key: str, page_number: int, stats: dict | None = None) -> bytes:
    pages = _fetch_pages(client, object_key, [page_number], stats)
    page = pages.get(page_number)
    if page is None or len(page) != PAGE_SIZE:
        raise ValueError(f"Unable to read SQLite page {page_number}")
    return page


def _remote_schema_objects(client, object_key: str):
    page = _remote_sqlite_page(client, object_key, 1)
    if len(page) != PAGE_SIZE or not page.startswith(b"SQLite format 3\x00") or page[100] != 0x0D:
        raise ValueError("Unsupported or unreadable SQLite schema page")
    count = int.from_bytes(page[103:105], "big")
    objects = []
    usable = PAGE_SIZE - page[20]
    for i in range(count):
        ptr = int.from_bytes(page[108 + 2 * i:110 + 2 * i], "big")
        payload_size, pos = _sqlite_varint(page, ptr)
        _, pos = _sqlite_varint(page, pos)
        if payload_size > usable - 35 or pos + payload_size > len(page):
            raise ValueError("sqlite_schema overflow cell is unsupported")
        values = _sqlite_record(page[pos:pos + payload_size])
        if len(values) >= 5:
            objects.append({"type": values[0], "name": values[1], "table_name": values[2],
                            "root_page": values[3], "sql": values[4]})
    return objects


def _remote_key_compare(value, target) -> int:
    if value is None:
        return -1 if target is not None else 0
    if isinstance(value, bytes):
        return 1
    if isinstance(value, str):
        t = str(target)
        return (value > t) - (value < t)
    if isinstance(value, int):
        if isinstance(target, int):
            return (value > target) - (value < target)
        if isinstance(target, str) and target.isdigit():
            n = int(target)
            return (value > n) - (value < n)
        return -1
    return 1


_UNPARSED_KEY = object()


def _remote_find_index_entry_rowids(client, object_key: str, root_page: int, target: str,
                                    max_pages: int | None = None, stats: dict | None = None):
    """Walk an index B-tree. Each level is one batched fetch instead of N reads.

    Handles duplicate keys across both interior separator cells and sibling
    leaves so no matching rowid (e.g. multiple records sharing one Aadhar) is dropped.
    """
    max_pages = max_pages or MAX_INDEX_PAGES
    results = []
    pages_walked = 0
    visited = set()
    frontier = [(root_page, _UNPARSED_KEY, _UNPARSED_KEY)]

    while frontier and pages_walked < max_pages:
        if _deadline_hit(stats):
            if stats is not None:
                stats["truncated"] = True
            break
        frontier = [item for item in frontier if item[0] not in visited]
        if not frontier:
            break
        for page_number, _, _ in frontier:
            visited.add(page_number)
        pages_walked += len(frontier)
        page_map = _fetch_pages(client, object_key, [item[0] for item in frontier], stats)
        next_frontier = []

        for page_number, lo, hi in frontier:
            page = page_map.get(page_number)
            if page is None:
                continue
            page_type = page[0]
            if page_type == 0x0A:                       # leaf
                count = int.from_bytes(page[3:5], "big")
                for i in range(count):
                    offset = int.from_bytes(page[8 + 2 * i:10 + 2 * i], "big")
                    payload_size, pos = _sqlite_varint(page, offset)
                    if payload_size > PAGE_SIZE or pos + payload_size > PAGE_SIZE:
                        continue
                    values = _sqlite_record(page[pos:pos + payload_size])
                    if not values:
                        continue
                    key = values[0]
                    if _remote_key_compare(key, target) == 0 and isinstance(values[-1], int):
                        results.append(values[-1])
                continue
            if page_type != 0x02:
                raise ValueError(f"Unexpected index page type: {page_type}")
            count = int.from_bytes(page[3:5], "big")
            right_child = int.from_bytes(page[8:12], "big")
            children = []
            for i in range(count):
                offset = int.from_bytes(page[12 + 2 * i:14 + 2 * i], "big")
                child = int.from_bytes(page[offset:offset + 4], "big")
                payload_size, pos = _sqlite_varint(page, offset + 4)
                sep_key = _UNPARSED_KEY
                if payload_size <= PAGE_SIZE and pos + payload_size <= PAGE_SIZE:
                    vals = _sqlite_record(page[pos:pos + payload_size])
                    if vals:
                        sep_key = vals[0]
                        # Interior index cells in SQLite are real index entries;
                        # capture matching rowids sitting directly on the separator.
                        if _remote_key_compare(sep_key, target) == 0 and isinstance(vals[-1], int):
                            results.append(vals[-1])
                children.append((child, sep_key))
            children.append((right_child, _UNPARSED_KEY))
            if PREFETCH_ENABLED and len(children) <= 32:
                _prefetch_pages(client, object_key, [child for child, _ in children])
            for i, (child, sep_key) in enumerate(children):
                child_lo = lo if i == 0 else children[i - 1][1]
                child_hi = hi if i == count else sep_key
                # Strict inequalities keep duplicate keys on BOTH sides of a separator.
                if child_lo is not _UNPARSED_KEY and _remote_key_compare(child_lo, target) > 0:
                    continue
                if child_hi is not _UNPARSED_KEY and _remote_key_compare(child_hi, target) < 0:
                    continue
                if child not in visited:
                    next_frontier.append((child, child_lo, child_hi))
        frontier = next_frontier

    seen = set()
    unique = []
    for rowid in results:
        if rowid not in seen:
            seen.add(rowid)
            unique.append(rowid)
    return unique, pages_walked


def _remote_read_overflow_record(client, object_key: str, page, pos, payload_size, usable, stats):
    local_size = (usable - 35)
    local_size = local_size - ((local_size - 12) % (usable - 4))
    local = page[pos:pos + local_size]
    rest = payload_size - local_size
    next_page = int.from_bytes(page[pos + local_size:pos + local_size + 4], "big")
    chunks = [local]
    guard = 0
    while rest > 0 and next_page:
        if guard > 10000:
            raise ValueError("Overflow chain exceeded safety limit")
        guard += 1
        overflow = _remote_sqlite_page(client, object_key, next_page, stats)
        chunk = overflow[4:4 + min(rest, usable - 4)]
        chunks.append(chunk)
        rest -= len(chunk)
        next_page = int.from_bytes(overflow[0:4], "big")
    return _sqlite_record(b"".join(chunks))


def _resolve_overflow_batch(client, object_key: str, requests, stats: dict | None = None):
    """Resolve every overflow chain of one level in parallel (batched reads)."""
    states = []
    for rowid, page, pos, payload_size, usable in requests:
        local_size = (usable - 35)
        local_size = local_size - ((local_size - 12) % (usable - 4))
        local = page[pos:pos + local_size]
        rest = payload_size - local_size
        next_page = int.from_bytes(page[pos + local_size:pos + local_size + 4], "big") if rest > 0 else 0
        states.append({"rowid": rowid, "chunks": [local], "rest": rest,
                       "next": next_page, "usable": usable, "guard": 0})

    while True:
        pending = [s for s in states if s["rest"] > 0 and s["next"]]
        if not pending:
            break
        page_map = _fetch_pages(client, object_key, [s["next"] for s in pending], stats)
        for state in pending:
            if state["guard"] > 10000:
                state["rest"] = 0
                continue
            state["guard"] += 1
            overflow = page_map.get(state["next"])
            if overflow is None:
                state["rest"] = 0
                continue
            chunk = overflow[4:4 + min(state["rest"], state["usable"] - 4)]
            state["chunks"].append(chunk)
            state["rest"] -= len(chunk)
            state["next"] = int.from_bytes(overflow[0:4], "big")

    out = {}
    for state in states:
        try:
            out[state["rowid"]] = _sqlite_record(b"".join(state["chunks"]))
        except Exception:
            out[state["rowid"]] = None
    return out


def _remote_table_lookup_by_rowid(client, object_key: str, root_page: int, target_rowid: int,
                                  max_pages: int = 64, stats: dict | None = None):
    """Single-rowid lookup (kept for compatibility / fallbacks)."""
    page_numbers = [root_page]
    for _ in range(max_pages):
        page = _remote_sqlite_page(client, object_key, page_numbers[-1], stats)
        page_type = page[0]
        if page_type == 0x0D:
            count = int.from_bytes(page[3:5], "big")
            low, high = 0, count - 1
            while low <= high:
                mid = (low + high) // 2
                offset = int.from_bytes(page[8 + 2 * mid:10 + 2 * mid], "big")
                payload_size, pos = _sqlite_varint(page, offset)
                rowid, pos = _sqlite_varint(page, pos)
                if rowid == target_rowid:
                    usable = PAGE_SIZE - page[20]
                    max_local = usable - 35
                    if payload_size <= max_local and pos + payload_size <= PAGE_SIZE:
                        return _sqlite_record(page[pos:pos + payload_size])
                    return _remote_read_overflow_record(client, object_key, page, pos,
                                                        payload_size, usable, stats)
                if rowid < target_rowid:
                    low = mid + 1
                else:
                    high = mid - 1
            return None
        if page_type == 0x05:
            count = int.from_bytes(page[3:5], "big")
            right_child = int.from_bytes(page[8:12], "big")
            low, high = 0, count - 1
            chosen = right_child
            while low <= high:
                mid = (low + high) // 2
                offset = int.from_bytes(page[12 + 2 * mid:14 + 2 * mid], "big")
                child = int.from_bytes(page[offset:offset + 4], "big")
                key, _ = _sqlite_varint(page, offset + 4)
                if target_rowid <= key:
                    chosen = child
                    high = mid - 1
                else:
                    low = mid + 1
            page_numbers.append(chosen)
            continue
        raise ValueError(f"Unexpected table B-tree page type: {page_type}")
    raise ValueError("Table B-tree traversal exceeded safety limit")


def _remote_table_lookup_many(client, object_key: str, root_page: int, rowids,
                              stats: dict | None = None):
    """Resolve many rowids at once, level by level, in parallel.

    v4 opened a thread per rowid and each thread walked root->leaf independently:
    N rows = N * depth sequential-ish round trips. Here every level is a single
    batched fetch for all pending rowids.
    """
    rowids = [r for r in dict.fromkeys(rowids) if isinstance(r, int)]
    if not rowids:
        return {}
    results: dict = {}
    overflow_requests = []
    pending = {root_page: rowids}
    usable_by_page = {}

    for _ in range(64):
        if not pending or _deadline_hit(stats):
            break
        page_map = _fetch_pages(client, object_key, list(pending.keys()), stats)
        next_pending = defaultdict(list)
        for page_number, wanted_rowids in pending.items():
            page = page_map.get(page_number)
            if page is None:
                continue
            page_type = page[0]
            usable = PAGE_SIZE - page[20]
            usable_by_page[page_number] = usable
            if page_type == 0x0D:
                count = int.from_bytes(page[3:5], "big")
                offsets = []
                for i in range(count):
                    offset = int.from_bytes(page[8 + 2 * i:10 + 2 * i], "big")
                    payload_size, pos = _sqlite_varint(page, offset)
                    rid, pos2 = _sqlite_varint(page, pos)
                    offsets.append((rid, offset, payload_size, pos2))
                for target_rowid in wanted_rowids:
                    low, high = 0, len(offsets) - 1
                    found = None
                    while low <= high:
                        mid = (low + high) // 2
                        if offsets[mid][0] == target_rowid:
                            found = offsets[mid]
                            break
                        if offsets[mid][0] < target_rowid:
                            low = mid + 1
                        else:
                            high = mid - 1
                    if not found:
                        continue
                    _, offset, payload_size, pos = found
                    max_local = usable - 35
                    if payload_size <= max_local and pos + payload_size <= PAGE_SIZE:
                        results[target_rowid] = _sqlite_record(page[pos:pos + payload_size])
                    else:
                        overflow_requests.append((target_rowid, page, pos, payload_size, usable))
                continue
            if page_type == 0x05:
                count = int.from_bytes(page[3:5], "big")
                right_child = int.from_bytes(page[8:12], "big")
                keys = []
                for i in range(count):
                    offset = int.from_bytes(page[12 + 2 * i:14 + 2 * i], "big")
                    child = int.from_bytes(page[offset:offset + 4], "big")
                    key, _ = _sqlite_varint(page, offset + 4)
                    keys.append((key, child))
                if PREFETCH_ENABLED and len(keys) <= 32:
                    _prefetch_pages(client, object_key, [child for _, child in keys] + [right_child])
                for target_rowid in wanted_rowids:
                    chosen = right_child
                    low, high = 0, len(keys) - 1
                    while low <= high:
                        mid = (low + high) // 2
                        if target_rowid <= keys[mid][0]:
                            chosen = keys[mid][1]
                            high = mid - 1
                        else:
                            low = mid + 1
                    next_pending[chosen].append(target_rowid)
                continue
            raise ValueError(f"Unexpected table B-tree page type: {page_type}")
        pending = dict(next_pending)

    if overflow_requests:
        results.update(_resolve_overflow_batch(client, object_key, overflow_requests, stats))
    return results


def _parse_column_names(table_sql: str):
    col_block = re.search(r"\((.*)\)\s*$", table_sql or "", flags=re.DOTALL)
    names = []
    if not col_block:
        return names
    depth = 0
    token = ""
    for ch in col_block.group(1):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            names.append(token.strip()); token = ""
        else:
            token += ch
    if token.strip():
        names.append(token.strip())
    result = []
    for part in names:
        tokens = part.split()
        if not tokens:
            continue
        ident = tokens[0].strip('"[]`')
        if ident.upper() in {"PRIMARY", "UNIQUE", "CHECK", "FOREIGN", "CONSTRAINT"}:
            continue
        result.append(ident)
    return result


def _fmt_address(addr):
    if not isinstance(addr, str):
        return addr
    parts = [p.strip() for p in addr.split("!") if p and p.strip()]
    return ", ".join(parts)


def _find_index_for_column(objects: list, table_name: str, target_column: str):
    for obj in objects:
        if obj["type"] != "index" or obj.get("table_name") != table_name:
            continue
        sql = obj.get("sql") or ""
        m = re.search(
            r'\bON\s+(?:' + re.escape(table_name) + r'|"' + re.escape(table_name) + r'"|\[' + re.escape(table_name) + r'\])\s*\(\s*(?:"([^"]+)"|\[([^\]]+)\]|([A-Za-z_][A-Za-z0-9_]*))',
            sql, flags=re.IGNORECASE,
        )
        if not m:
            continue
        col = next((c for c in m.groups() if c), None)
        if col and col.lower() == target_column.lower():
            return obj
    return None


def _find_all_indexes_for_table(objects: list, table_name: str):
    out = []
    for obj in objects:
        if obj["type"] != "index" or obj.get("table_name") != table_name:
            continue
        sql = obj.get("sql") or ""
        m = re.search(
            r'\bON\s+(?:' + re.escape(table_name) + r'|"' + re.escape(table_name) + r'"|\[' + re.escape(table_name) + r'\])\s*\(\s*(?:"([^"]+)"|\[([^\]]+)\]|([A-Za-z_][A-Za-z0-9_]*))',
            sql, flags=re.IGNORECASE,
        )
        if not m:
            continue
        col = next((c for c in m.groups() if c), None)
        if col and isinstance(obj.get("root_page"), int) and obj["root_page"] >= 2:
            out.append((col.lower(), obj))
    return out


def _extract_alternate_number(row: dict) -> str | None:
    for field in ALT_FIELD_NAMES:
        if field in row:
            raw = row.get(field)
            if raw is None:
                continue
            s = str(raw).strip()
            if not s:
                continue
            low = s.lower()
            if low in {"not available", "n/a", "na", "none", "-", "null", "nil"}:
                continue
            digits = re.sub(r"\D", "", s)
            if len(digits) >= 10:
                return digits
    return None


def _extract_id_value(row: dict) -> tuple[str | None, str | None]:
    for field in ID_FIELD_NAMES:
        if field in row:
            raw = row.get(field)
            if raw is None:
                continue
            s = str(raw).strip()
            if not s:
                continue
            low = s.lower()
            if low in {"not available", "n/a", "na", "none", "-", "null", "nil"}:
                continue
            digits = re.sub(r"\D", "", s)
            if len(digits) >= 6:
                return field, s
    return None, None


# ── DB CONTEXT CACHE ──
_DB_CONTEXT_CACHE = {}
_DB_CONTEXT_LOCK = threading.Lock()


def _db_context_cached(client, db_name: str, db_config: dict):
    cache_key = (db_name, db_config["object_key"])
    now = time.monotonic()
    with _DB_CONTEXT_LOCK:
        cached = _DB_CONTEXT_CACHE.get(cache_key)
        if cached and now - cached[0] < DB_CONTEXT_CACHE_TTL:
            return cached[1]
    ctx = _db_context(client, db_name, db_config)
    with _DB_CONTEXT_LOCK:
        _DB_CONTEXT_CACHE[cache_key] = (now, ctx)
    return ctx


def _db_context(client, db_name: str, db_config: dict):
    object_key = db_config["object_key"]
    objects = _remote_schema_objects(client, object_key)
    table_name = db_config["table"]
    table_obj = next((o for o in objects if o["type"] == "table" and o["name"] == table_name), None)
    if not table_obj or not isinstance(table_obj.get("root_page"), int) or table_obj["root_page"] < 2:
        raise ValueError(f"{db_name}: table '{table_name}' not found")
    index_obj = next((o for o in objects if o["type"] == "index"
                      and o["name"] == db_config["mobile_index"] and o["table_name"] == table_name), None)
    column_names = _parse_column_names(table_obj.get("sql") or "")
    alt_indexes = []
    for col_lower, obj in _find_all_indexes_for_table(objects, table_name):
        if col_lower in {c.lower() for c in ALT_FIELD_NAMES}:
            alt_indexes.append((col_lower, obj))
    return {
        "object_key": object_key, "objects": objects,
        "table_obj": table_obj, "index_obj": index_obj,
        "table_root": int(table_obj["root_page"]),
        "index_root": int(index_obj["root_page"]) if index_obj and isinstance(index_obj.get("root_page"), int) and index_obj["root_page"] >= 2 else None,
        "column_names": column_names, "alt_indexes": alt_indexes,
        "db_name": db_name,
    }


def _lookup_rows_by_index(client, object_key: str, index_root: int, table_root: int,
                          column_names: list, target: str, stats: dict,
                          source_meta: dict, max_rowids: int | None = None,
                          max_pages: int | None = None, max_rows: int | None = None):
    rowids, index_pages = _remote_find_index_entry_rowids(
        client, object_key, index_root, target, max_pages=max_pages, stats=stats)
    if stats is not None:
        stats["index_pages"] = stats.get("index_pages", 0) + index_pages
        stats["rowids_found"] = stats.get("rowids_found", 0) + len(rowids)
    if not rowids:
        return []
    rowid_cap = max_rowids if max_rowids else MAX_ROWIDS_PER_LOOKUP
    if len(rowids) > rowid_cap:
        rowids = rowids[:rowid_cap]
        if stats is not None:
            stats["rowids_capped"] = True
    records = _remote_table_lookup_many(client, object_key, table_root, rowids, stats)
    rows = []
    for rowid in rowids:
        record = records.get(rowid)
        if record is None:
            continue
        row = {name: (record[i] if i < len(record) else None)
               for i, name in enumerate(column_names)} if column_names else {}
        row["formatted_address"] = _fmt_address(row.get("address"))
        row.update(source_meta)
        rows.append(row)
        if max_rows and len(rows) >= max_rows:
            if stats is not None:
                stats["rows_capped"] = True
            break
    return rows


def _lookup_by_id_in_db_ctx(client, ctx: dict, target: str, stats: dict,
                            max_rowids: int | None = None, max_pages: int | None = None,
                            max_rows: int | None = None):
    object_key = ctx["object_key"]
    table_root = ctx["table_root"]
    column_names = ctx["column_names"]
    objects = ctx["objects"]
    table_obj = ctx["table_obj"]
    source_meta = {"source_db": ctx["db_name"], "source_type": "sqlite"}
    rows = []
    id_columns = [c for c in column_names if c.lower() in ID_COLUMN_CANDIDATES]
    for id_col in id_columns:
        idx = _find_index_for_column(objects, "users", id_col)
        if idx and isinstance(idx.get("root_page"), int) and idx["root_page"] >= 2:
            rows.extend(_lookup_rows_by_index(
                client, object_key, int(idx["root_page"]), table_root,
                column_names, target, stats, source_meta,
                max_rowids=max_rowids, max_pages=max_pages, max_rows=max_rows))
        else:
            table_sql = (table_obj.get("sql") or "").lower()
            if re.search(r'\b' + re.escape(id_col.lower()) + r'\b\s+integer\s+primary\s+key', table_sql) and target.isdigit():
                rec = _remote_table_lookup_by_rowid(client, object_key, table_root, int(target), stats=stats)
                if rec is not None:
                    r = {n: (rec[i] if i < len(rec) else None) for i, n in enumerate(column_names)}
                    r["formatted_address"] = _fmt_address(r.get("address"))
                    r.update(source_meta)
                    rows.append(r)
        if max_rows and len(rows) >= max_rows:
            if stats is not None:
                stats["rows_capped"] = True
            break
    return rows


def _lookup_by_email_in_ctx(client, ctx: dict, target: str, stats: dict,
                            max_rowids: int | None = None, max_rows: int | None = None):
    """SQLite `email` index lookup (idx_email exists on both users tables)."""
    idx = _find_index_for_column(ctx["objects"], "users", "email")
    if not idx or not isinstance(idx.get("root_page"), int) or idx["root_page"] < 2:
        return []
    return _lookup_rows_by_index(
        client, ctx["object_key"], int(idx["root_page"]), ctx["table_root"],
        ctx["column_names"], target, stats,
        {"source_db": ctx["db_name"], "source_type": "sqlite"},
        max_rowids=max_rowids, max_rows=max_rows)


def _primary_only_in_ctx(client, ctx: dict, target: str, stats: dict):
    if ctx["index_root"] is None:
        return []
    return _lookup_rows_by_index(
        client, ctx["object_key"], ctx["index_root"], ctx["table_root"],
        ctx["column_names"], target, stats,
        {"source_db": ctx["db_name"], "source_type": "sqlite"},
    )


def _rows_for_target(client, ctx: dict, target: str, stats: dict):
    """Primary rows + every alt-index hit for one value, de-duplicated and capped."""
    rows = _primary_only_in_ctx(client, ctx, target, stats)
    for _col, obj in ctx["alt_indexes"]:
        if _deadline_hit(stats):
            stats["truncated"] = True
            break
        try:
            rows.extend(_lookup_rows_by_index(
                client, ctx["object_key"], int(obj["root_page"]), ctx["table_root"],
                ctx["column_names"], target, stats,
                {"source_db": ctx["db_name"], "source_type": "sqlite"},
            ))
        except Exception:
            continue
    seen, uniq = set(), []
    for r in rows:
        k = _row_identity(r)
        if k in seen:
            continue
        seen.add(k)
        uniq.append(r)
    if len(uniq) > MAX_ROWS_PER_LOOKUP:
        uniq = uniq[:MAX_ROWS_PER_LOOKUP]
    return uniq


def _alt_chain_in_ctx(client, ctx: dict, target: str, stats: dict,
                      depth: int = 0, visited: set | None = None,
                      max_nodes: int | None = None, max_depth: int | None = None):
    """Breadth-first alt-number resolution with hard node/time ceilings.

    The v5 draft recursed from inside pool workers, so a worker waited on children
    that needed the very same pool: /db/lookup-alt never returned. Now each level is
    fanned out once from the calling thread and its results feed the next level.
    """
    visited = visited if visited is not None else set()
    max_nodes = MAX_ALT_NODES if max_nodes is None else max_nodes
    max_depth = MAX_RESOLVE_DEPTH if max_depth is None else max_depth
    root_key = f"{ctx['db_name']}:{target}"
    if root_key in visited or depth > max_depth:
        return []
    visited.add(root_key)

    budget = {"nodes": max_nodes, "rows": MAX_TOTAL_ROWS}
    rows = _rows_for_target(client, ctx, target, stats)
    budget["rows"] -= len(rows)

    level, level_depth = rows, depth
    while level and level_depth < max_depth:
        if _deadline_hit(stats) or budget["nodes"] <= 0 or budget["rows"] <= 0:
            stats["truncated"] = True
            break
        pairs = []
        for row in level:
            alt = _extract_alternate_number(row)
            if not alt or alt == str(row.get("mobile") or ""):
                continue
            alt_key = f"{ctx['db_name']}:{alt}"
            if alt_key in visited:
                continue
            if budget["nodes"] <= 0:
                stats["truncated"] = True
                break
            visited.add(alt_key)
            budget["nodes"] -= 1
            row["alt_number"] = alt
            row.setdefault("alt_data", [])
            pairs.append((row, alt))
        if not pairs:
            break

        futures = {_ALT_POOL.submit(_rows_for_target, client, ctx, alt, stats): (row, alt)
                   for row, alt in pairs}
        next_level = []
        try:
            for future in concurrent.futures.as_completed(
                    futures, timeout=_remaining_seconds(stats, 1.0)):
                row, alt = futures[future]
                try:
                    found = future.result()
                except Exception as exc:
                    row["alt_error"] = str(exc)[:200]
                    found = []
                row["alt_data"] = found
                if found:
                    budget["rows"] -= len(found)
                    next_level.extend(found)
        except concurrent.futures.TimeoutError:
            # never let one slow branch hold the whole response hostage
            stats["truncated"] = True
            for pending, (row, _alt) in futures.items():
                if pending.done():
                    continue
                pending.cancel()
                row.setdefault("alt_data", [])
                row.setdefault("alt_error", "timeout")
        if not next_level:
            break
        level = next_level
        level_depth += 1
    return rows


def _full_resolve_in_ctx(client, ctx: dict, target: str, stats: dict,
                         depth: int = 0, visited: set | None = None,
                         budget: dict | None = None):
    visited = visited if visited is not None else set()
    if budget is None:
        budget = {"nodes": MAX_ALT_NODES, "rows": MAX_TOTAL_ROWS}
    visit_key = f"{ctx['db_name']}:{target}"
    if visit_key in visited or depth > MAX_RESOLVE_DEPTH:
        return []
    visited.add(visit_key)

    rows = _rows_for_target(client, ctx, target, stats)
    budget["rows"] -= len(rows)
    for row in rows:
        if _deadline_hit(stats) or budget["nodes"] <= 0 or budget["rows"] <= 0:
            stats["truncated"] = True
            break
        alt = _extract_alternate_number(row)
        if alt and alt != str(row.get("mobile") or ""):
            alt_key = f"{ctx['db_name']}:{alt}"
            if alt_key not in visited:
                visited.add(alt_key)
                budget["nodes"] -= 1
                row["alt_number"] = alt
                row["alt_data"] = _full_resolve_in_ctx(client, ctx, alt, stats,
                                                       depth + 1, visited, budget)
                budget["rows"] -= len(row["alt_data"])
        id_field, id_val = _extract_id_value(row)
        if id_field and id_val:
            id_key = f"id:{ctx['db_name']}:{id_val}"
            if id_key not in visited and budget["nodes"] > 0:
                visited.add(id_key)
                budget["nodes"] -= 1
                id_rows = _lookup_by_id_in_db_ctx(client, ctx, id_val, stats)
                for ir in id_rows:
                    alt2 = _extract_alternate_number(ir)
                    if alt2 and alt2 != str(ir.get("mobile") or "") and budget["nodes"] > 0:
                        alt2_key = f"{ctx['db_name']}:{alt2}"
                        if alt2_key not in visited:
                            visited.add(alt2_key)
                            budget["nodes"] -= 1
                            ir["alt_number"] = alt2
                            ir["alt_data"] = _full_resolve_in_ctx(client, ctx, alt2, stats,
                                                                  depth + 2, visited, budget)
                row["id_field"] = id_field
                row["id_number"] = id_val
                row["id_data"] = id_rows
    return rows


# ─────────────── v5.1: match helpers + unified "all data" graph ───────────────
_ID_KEY_NORM = {
    "id", "aadhar", "aadhaar", "idnumber", "aadharnumber", "aadhaarnumber",
    "uid", "uidai", "uidnumber", "aadharno", "aadhaarno", "aadharnumber",
}


def _norm_key(name) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name or "").lower())


def _row_id_values(row: dict):
    """Every aadhar/id-like value of a row (handles id, aadhar and aadharNumber)."""
    out = []
    for key, value in row.items():
        if key.startswith("_"):
            continue
        if value is None:
            continue
        if _norm_key(key) in _ID_KEY_NORM:
            if isinstance(value, float) and value.is_integer():
                digits = str(int(value))
            else:
                digits = re.sub(r"\D", "", str(value))
            if digits:
                out.append(digits)
    return out


def _annotate_match(rows: list, target: str, overwrite: bool = True):
    """Tell the caller *why* a row matched: mobile / alt / aadhar / email / related."""
    digits = _digits(target)
    low = str(target).strip().lower()
    for row in rows:
        labels = []
        if digits:
            if _digits(row.get("mobile") or "") == digits:
                labels.append("mobile")
            alt = _extract_alternate_number(row)
            if alt and alt == digits:
                labels.append("alt")
            if any(v == digits for v in _row_id_values(row)):
                labels.append("aadhar")
        email = str(row.get("email") or "").strip().lower()
        if email and email == low:
            labels.append("email")
        if overwrite or not row.get("matched_by"):
            row["matched_by"] = ",".join(labels) if labels else "related"
    return rows


def _row_identity(row: dict):
    return (str(row.get("source_db") or row.get("source_dataset") or ""),
            _digits(row.get("mobile") or row.get("phoneNumber") or ""),
            _digits(row.get("alt") or row.get("otherNumber") or ""),
            _digits(row.get("id") or row.get("aadhar") or row.get("aadharNumber") or ""),
            str(row.get("name") or row.get("Name") or "").strip().lower(),
            str(row.get("email") or row.get("Email") or "").strip().lower(),
            str(row.get("address") or row.get("Address") or "").strip().lower())


def _aadhar_row_key(row: dict):
    """Cross-source dedup key for Aadhar-only results (collapses SQLite/Parquet dupes)."""
    return (_digits(row.get("phoneNumber") or row.get("mobile") or ""),
            _digits(row.get("aadharNumber") or row.get("id") or row.get("aadhar") or ""),
            str(row.get("name") or row.get("Name") or "").strip().lower(),
            str(row.get("email") or row.get("Email") or "").strip().lower(),
            str(row.get("address") or row.get("Address") or "").strip().lower())


def _next_values(row: dict):
    """Values reachable from one row: alt number, mobile, aadhar/id, email."""
    out = []
    alt = _extract_alternate_number(row)
    if alt:
        out.append(("value", alt))
    mobile = _digits(row.get("mobile") or "")
    if mobile:
        out.append(("value", mobile))
    for digits in _row_id_values(row):
        out.append(("id", digits))
    email = str(row.get("email") or "").strip().lower()
    if email and "@" in email:
        out.append(("email", email))
    return out


def _full_graph_in_ctx(client, ctx: dict, target: str, stats: dict):
    """/db/lookup-all ka dimaag: ek value se poora graph.

    number/alt -> us record ka alt, mobile, aadhar/id -> us aadhar ke saare
    records -> unke alt/mobile/aadhar -> email ... sab ek hi flat list me,
    har row par `matched_value` + `matched_by` + `match_depth`.
    """
    target = str(target or "").strip()
    if not target:
        return []
    budget = {"nodes": GRAPH_MAX_NODES, "rows": GRAPH_MAX_ROWS}
    visited_values = set()
    seen_rows = set()
    out = []
    if "@" in target:
        queue = [("email", target.lower(), 0)]
    else:
        queue = [("value", target, 0)]
        if target.isdigit() and 6 <= len(target) <= 20:
            # the same digits can also be an aadhar/id — always try both
            queue.append(("id", target, 0))

    while queue and budget["nodes"] > 0 and budget["rows"] > 0:
        if _deadline_hit(stats):
            stats["truncated"] = True
            break
        kind, value, depth = queue.pop(0)
        key = f"{kind}:{value}"
        if key in visited_values:
            continue
        visited_values.add(key)
        budget["nodes"] -= 1
        try:
            if kind == "email":
                rows = _lookup_by_email_in_ctx(client, ctx, value, stats)
            elif kind == "id":
                rows = _lookup_by_id_in_db_ctx(
                    client, ctx, value, stats,
                    max_rowids=MAX_AADHAR_ROWIDS, max_pages=MAX_AADHAR_INDEX_PAGES,
                    max_rows=MAX_AADHAR_ROWS)
            else:
                rows = _rows_for_target(client, ctx, value, stats)
        except Exception as exc:                       # noqa: BLE001
            stats.setdefault("errors", []).append({"value": value, "error": str(exc)[:200]})
            continue
        fresh = []
        for row in rows:
            ident = _row_identity(row)
            row["matched_value"] = value
            if kind == "value":
                row["matched_by"] = ",".join(_match_labels(row, value)) or "related"
            else:
                row["matched_by"] = "aadhar" if kind == "id" else kind
            row["match_depth"] = depth
            if ident in seen_rows:
                continue
            seen_rows.add(ident)
            out.append(row)
            fresh.append(row)
            budget["rows"] -= 1
            if budget["rows"] <= 0:
                stats["truncated"] = True
                break
        if depth >= GRAPH_MAX_DEPTH:
            continue
        for row in fresh:
            for nxt_kind, nxt_value in _next_values(row):
                nkey = f"{nxt_kind}:{nxt_value}"
                if nkey not in visited_values and nxt_kind and nxt_value:
                    queue.append((nxt_kind, nxt_value, depth + 1))
    stats["graph_nodes"] = len(visited_values)
    stats["graph_rows"] = len(out)
    return out


def _match_labels(row: dict, value: str):
    digits = _digits(value)
    low = str(value).strip().lower()
    labels = []
    if digits:
        if _digits(row.get("mobile") or "") == digits:
            labels.append("mobile")
        alt = _extract_alternate_number(row)
        if alt and alt == digits:
            labels.append("alt")
        if any(v == digits for v in _row_id_values(row)):
            labels.append("aadhar")
    email = str(row.get("email") or "").strip().lower()
    if email and email == low:
        labels.append("email")
    return labels


# ─────────────────────── SQLITE PARALLEL EXECUTOR ──
def _worker_primary(client, db_name, cfg, target):
    """Unified number + alt + alt-only lookup: mobile and every alt index + alt chain."""
    ctx = _db_context_cached(client, db_name, cfg)
    stats = _new_stats(db_name, "number_alt_unified")
    rows = _alt_chain_in_ctx(client, ctx, target, stats)
    return _annotate_match(rows, target), stats, None


def _worker_email(client, db_name, cfg, target):
    """SQLite email index (idx_email) — email se bhi record nikalta hai."""
    ctx = _db_context_cached(client, db_name, cfg)
    stats = _new_stats(db_name, "email")
    rows = _lookup_by_email_in_ctx(client, ctx, target, stats)
    return _annotate_match(rows, target), stats, None


def _worker_aadhar_strict(client, db_name, cfg, target):
    """v5.1: "jitna bhi us aadhar se match kare, sab" — purane 120-rowid / 200-row
    caps hata diye; ab MAX_AADHAR_* tak sab records aate hain."""
    ctx = _db_context_cached(client, db_name, cfg)
    stats = _new_stats(db_name, "aadhar_strict")
    stats["_deadline"] = time.monotonic() + max(SQLITE_BUDGET_SECONDS, AADHAR_BUDGET_SECONDS)
    rows = _lookup_by_id_in_db_ctx(
        client, ctx, target, stats,
        max_rowids=MAX_AADHAR_ROWIDS, max_pages=MAX_AADHAR_INDEX_PAGES,
        max_rows=MAX_AADHAR_ROWS)
    filtered = _strict_aadhar_filter(rows, target)
    stats["rows_matched"] = len(filtered)
    return filtered, stats, None


def _worker_full(client, db_name, cfg, target):
    ctx = _db_context_cached(client, db_name, cfg)
    stats = _new_stats(db_name, "full_graph")
    stats["_deadline"] = time.monotonic() + max(SQLITE_BUDGET_SECONDS, GRAPH_BUDGET_SECONDS)
    rows = _full_graph_in_ctx(client, ctx, target, stats)
    return _annotate_match(rows, target), stats, None


def _universal_sqlite_worker(client, db_name: str, db_config: dict, target: str):
    """lookup-all ka SQLite part: number/alt/aadhar/email — poora graph."""
    ctx = _db_context_cached(client, db_name, db_config)
    stats = _new_stats(db_name, "universal")
    stats["_deadline"] = time.monotonic() + max(SQLITE_BUDGET_SECONDS, GRAPH_BUDGET_SECONDS)
    rows = _full_graph_in_ctx(client, ctx, target, stats)
    return _annotate_match(rows, target), stats


def _run_sqlite_workers(client, worker_fn, target):
    results, errors, stats_all = [], [], {}
    futures = {_TASK_POOL.submit(worker_fn, client, name, cfg, target): name
               for name, cfg in SQLITE_DATABASES.items()}
    try:
        iterator = concurrent.futures.as_completed(
            futures, timeout=max(SQLITE_BUDGET_SECONDS, AADHAR_BUDGET_SECONDS) + 20)
        for future in iterator:
            name = futures[future]
            try:
                rows, stats, err = future.result()
                if err:
                    errors.append(err)
                else:
                    results.extend(rows)
                    stats.pop("_deadline", None)
                    stats_all[name] = stats
            except Exception as exc:
                errors.append({"source": name, "type": "sqlite", "error": str(exc)})
    except concurrent.futures.TimeoutError:
        for pending, name in futures.items():
            if pending.done():
                continue
            pending.cancel()
            errors.append({"source": name, "type": "sqlite", "error": "timeout",
                           "detail": "worker exceeded its time budget"})
    return results, errors, stats_all


# ─────────────────────────── PARQUET ───────────────────────────
_S3FS_INSTANCE = None
_S3FS_LOCK = threading.Lock()
_PARQUET_META_CACHE: "OrderedDict[str, tuple[float, object, object]]" = OrderedDict()
_PARQUET_META_LOCK = threading.Lock()


def _s3fs_filesystem():
    global _S3FS_INSTANCE
    if _S3FS_INSTANCE is not None:
        return _S3FS_INSTANCE
    with _S3FS_LOCK:
        if _S3FS_INSTANCE is None:
            import s3fs
            _S3FS_INSTANCE = s3fs.S3FileSystem(
                key=ACCESS_KEY,
                secret=SECRET_KEY,
                skip_instance_cache=True,
                client_kwargs={"endpoint_url": ENDPOINT_URL, "region_name": "us-east-1"},
                config_kwargs={"s3": {"addressing_style": "path"},
                               "max_pool_connections": max(64, PARQUET_WORKERS * 6),
                               "retries": {"max_attempts": 3, "mode": "standard"}},
                default_block_size=_env_int("S3FS_BLOCK_SIZE", 8 * 1024 * 1024),
                default_cache_type="readahead",
            )
    return _S3FS_INSTANCE


def _parquet_meta(fs, object_key: str):
    """Footer metadata, cached. 0.4-0.5 MB per file, reused across requests."""
    now = time.monotonic()
    with _PARQUET_META_LOCK:
        cached = _PARQUET_META_CACHE.get(object_key)
        if cached and now - cached[0] < PARQUET_META_CACHE_TTL:
            _PARQUET_META_CACHE.move_to_end(object_key)
            return cached[1]
    import pyarrow.parquet as pq
    meta, last_error = None, None
    for attempt in range(4):
        try:
            with fs.open(f"{BUCKET_NAME}/{object_key}", "rb") as handle:
                meta = pq.ParquetFile(handle).metadata
            break
        except Exception as exc:  # noqa: BLE001 - transient socket errors
            last_error = exc
            if attempt < 3:
                time.sleep(0.2 * (2 ** attempt))
    if meta is None:
        raise last_error
    with _PARQUET_META_LOCK:
        _PARQUET_META_CACHE[object_key] = (now, meta)
        _PARQUET_META_CACHE.move_to_end(object_key)
        while len(_PARQUET_META_CACHE) > PARQUET_META_CACHE_LIMIT:
            _PARQUET_META_CACHE.popitem(last=False)
    return meta


def _schema_names(meta):
    return [meta.schema.column(i).name for i in range(meta.num_columns)]


def _stat_range(raw):
    """Return (min, max) as comparable python values, or None when unusable."""
    try:
        low, high = raw.min, raw.max
    except Exception:
        return None
    if low is None or high is None:
        return None
    if isinstance(low, bytes) or isinstance(high, bytes):
        try:
            low = low.decode("utf-8")
            high = high.decode("utf-8")
        except Exception:
            return None
    return low, high


def _digits(value):
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return re.sub(r"\D", "", str(value))


def _overlaps(low, high, target: str) -> bool:
    """Conservative check: could an exact match of `target` live inside [low, high]?

    Returns True (keep the row group) unless we are certain it cannot. Strings in
    these files are sometimes whitespace padded, so the padded variants are tested
    too; numeric columns are compared numerically. Anything unexpected keeps the
    row group — a wrong prune would hide a real record, which is worse than a slow
    lookup.
    """
    try:
        if isinstance(low, (int, float)) and isinstance(high, (int, float)):
            if target.isdigit():
                number = int(target)
                return low <= number <= high
            return True
        low_s, high_s = str(low), str(high)
        variants = {target}
        for pad in ("", " ", "  ", "\n", "\t", "\r", "\x00"):
            variants.add(pad + target)
            variants.add(target + pad)
        if any(low_s <= variant <= high_s for variant in variants):
            return True
        # pure-digit data: compare numerically (string and numeric order agree for
        # equal-length digit strings, which is how these files are partitioned)
        if target.isdigit():
            low_digits, high_digits = _digits(low_s), _digits(high_s)
            if (low_digits and high_digits
                    and low_digits.isdigit() and high_digits.isdigit()
                    and len(low_digits) == len(high_digits) == len(target)):
                return int(low_digits) <= int(target) <= int(high_digits)
        return False
    except Exception:
        return True


def _candidate_row_groups(meta, columns, target):
    names = _schema_names(meta)
    lower = {name.lower(): name for name in names}
    indexes = []
    for column in columns:
        real = lower.get(column.lower())
        if real is not None:
            indexes.append(names.index(real))
    if not indexes:
        return None, names                       # unknown schema -> scan everything
    candidates = []
    for rg_index in range(meta.num_row_groups):
        row_group = meta.row_group(rg_index)
        keep = False
        for column_index in indexes:
            stats = row_group.column(column_index).statistics
            if not stats or not stats.has_min_max:
                keep = True
                break
            bounds = _stat_range(stats)
            if bounds is None:
                keep = True
                break
            if _overlaps(bounds[0], bounds[1], target):
                keep = True
                break
        if keep:
            candidates.append(rg_index)
    return candidates, names


def _row_matches(value, target: str, target_digits: str) -> bool:
    """Exact match after trimming, case folding, and digit normalization."""
    if value is None:
        return False
    if isinstance(value, float) and value.is_integer():
        text = str(int(value))
    else:
        text = str(value).strip()
    if not text:
        return False
    if text == target or text.lower() == target.lower():
        return True
    if target_digits and target.isdigit() and re.fullmatch(r"[\d\s\-]+", text):
        return _digits(text) == target_digits
    return False


def _row_group_bytes(meta, rg_index: int) -> int:
    row_group = meta.row_group(rg_index)
    total = 0
    for i in range(row_group.num_columns):
        try:
            total += int(row_group.column(i).total_compressed_size or 0)
        except Exception:
            pass
    return total


def _scan_row_group(fs, object_key: str, rg_index: int, match_columns, target: str):
    """Read one row group and keep rows whose key column matches.

    By default the whole row group is read so the caller gets complete records
    (v4 behaviour). With PARQUET_COLUMNS=key only the key columns are read, which
    is much lighter but returns partial rows.
    """
    import pyarrow.parquet as pq
    path = f"{BUCKET_NAME}/{object_key}"
    target_digits = _digits(target) if target else ""
    columns = None if PARQUET_COLUMNS == "all" else match_columns
    with fs.open(path, "rb") as handle:
        table = pq.ParquetFile(handle).read_row_group(rg_index, columns=columns, use_threads=True)
    rows = table.to_pylist()
    return [row for row in rows
            if any(_row_matches(row.get(column), target, target_digits) for column in match_columns)]


def _probe_row_group(fs, object_key: str, rg_index: int, match_columns, target: str):
    """Cheap pass: read only the key columns and return matching row positions."""
    import pyarrow.parquet as pq
    path = f"{BUCKET_NAME}/{object_key}"
    target_digits = _digits(target) if target else ""
    with fs.open(path, "rb") as handle:
        table = pq.ParquetFile(handle).read_row_group(rg_index, columns=match_columns,
                                                      use_threads=True)
    positions = {}
    for column in match_columns:
        if column not in table.column_names:
            continue
        for index, value in enumerate(table.column(column).to_pylist()):
            if index in positions:
                continue
            if _row_matches(value, target, target_digits):
                positions[index] = True
    return sorted(positions)


def _read_rows_at(fs, object_key: str, rg_index: int, positions, deadline=None):
    """Second pass: full record for the rows found by the cheap probe.

    Streams the row group in batches instead of materialising the whole table.
    A 60 MB row group expands to a few hundred MB of Python objects — that is an
    instant OOM on a 512 MB instance — and reading it whole costs 20-40 s. Here we
    stop as soon as the last wanted row has been seen.
    """
    import pyarrow.parquet as pq
    path = f"{BUCKET_NAME}/{object_key}"
    wanted = sorted({int(p) for p in positions if int(p) >= 0})
    if not wanted:
        return []
    wanted_set = set(wanted)
    last_position = wanted[-1]
    out, seen = [], 0
    try:
        with fs.open(path, "rb") as handle:
            parquet_file = pq.ParquetFile(handle)
            for batch in parquet_file.iter_batches(batch_size=25000, row_group=rg_index,
                                                   use_threads=True):
                size = batch.num_rows
                if seen + size > wanted[0]:
                    block = batch.to_pylist()
                    for offset, row in enumerate(block):
                        if (seen + offset) in wanted_set:
                            out.append(row)
                seen += size
                if seen > last_position:
                    break
                if deadline is not None and time.monotonic() > deadline:
                    break
    except Exception:
        raise
    return out


def _search_parquet_file(fs, object_key: str, target: str, columns, prune_columns=None):
    """Pruned search: only row groups whose statistics can contain the value."""
    started = time.perf_counter()
    info = {"file": object_key, "row_groups_total": 0, "row_groups_scanned": 0,
            "row_groups_pruned": 0, "bytes_read_mb": 0, "partial": False}
    try:
        meta = _parquet_meta(fs, object_key)
    except Exception as exc:
        info["error"] = str(exc)
        return [], info
    info["row_groups_total"] = meta.num_row_groups
    names = _schema_names(meta)
    lower = {name.lower(): name for name in names}
    match_columns = [lower[c.lower()] for c in columns if c.lower() in lower]
    if not match_columns:
        match_columns = [name for name in names
                         if any(k in name.lower() for k in ("email", "phone", "mobile", "aadhar", "number", "id"))][:4]
    if not match_columns:
        info["skipped"] = "no matching columns"
        return [], info

    # Pruning must use the selective key column only: a secondary column such as
    # otherNumber has a very wide min/max range and would keep every row group.
    prune = [c for c in (prune_columns or []) if c and c.lower() in lower]
    if not prune:
        prune = match_columns[:1]
    candidates, _ = _candidate_row_groups(meta, prune, target)
    if candidates is None:
        candidates = list(range(meta.num_row_groups))
    info["row_groups_pruned"] = meta.num_row_groups - len(candidates)
    if not candidates:
        info["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
        return [], info

    # keep the download inside a sane budget: candidates are key-range ordered, so
    # scanning the first ones is the best guess when a value is very common
    selected = []
    budget = PARQUET_MAX_BYTES
    for rg in candidates:
        size = _row_group_bytes(meta, rg)
        if selected and (len(selected) >= PARQUET_MAX_ROW_GROUPS or size > budget):
            info["partial"] = True
            break
        selected.append(rg)
        budget -= size
    if len(candidates) > len(selected):
        info["partial"] = True

    # pass 1: key columns only (a fraction of a row group) -> matching positions
    predictions = {}
    probes = {_PARQUET_POOL.submit(_probe_row_group, fs, object_key, rg, match_columns, target): rg
              for rg in selected}
    for future in concurrent.futures.as_completed(probes):
        rg = probes[future]
        info["row_groups_scanned"] += 1
        try:
            positions = future.result()
        except Exception as exc:
            info.setdefault("errors", []).append({"row_group": rg, "error": str(exc)})
            continue
        if positions:
            predictions[rg] = positions
        if time.perf_counter() - started > PARQUET_BUDGET_SECONDS:
            info["partial"] = True
            break

    rows = []
    if predictions:
        # pass 2: full records, only for row groups that actually matched
        if PARQUET_COLUMNS == "all":
            read_deadline = started + PARQUET_BUDGET_SECONDS
            fetches = {_PARQUET_POOL.submit(_read_rows_at, fs, object_key, rg, positions, read_deadline): rg
                       for rg, positions in list(predictions.items())[:PARQUET_MAX_ROW_GROUPS]}
            for future in concurrent.futures.as_completed(fetches):
                rg = fetches[future]
                info["bytes_read_mb"] += round(_row_group_bytes(meta, rg) / 1048576, 1)
                try:
                    matched = future.result()
                except Exception as exc:
                    info.setdefault("errors", []).append({"row_group": rg, "error": str(exc)})
                    continue
                for row in matched:
                    row["_row_group"] = rg
                    rows.append(row)
        else:
            rows = [{"_row_group": rg,
                     "matched_rows": len(positions),
                     "note": "PARQUET_COLUMNS=key: only match counts are returned"}
                    for rg, positions in predictions.items()]
    info["matched_row_groups"] = len(predictions)
    info["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
    info["bytes_read_mb"] = round(info["bytes_read_mb"], 1)
    return rows, info


def _dataset_accepts(dataset_name: str, target: str) -> bool:
    """Cheap applicability check so an e-mail never triggers a 100 GB phone scan."""
    if "@" in target:
        return dataset_name == "userdata_email"
    if target.isdigit():
        return dataset_name != "userdata_email"
    return True


def _lookup_in_parquet_dataset(fs, dataset_name: str, dataset_config: dict, target: str):
    """Search every file of a dataset in parallel, pruning whole files by range."""
    keys = dataset_config["keys"]
    columns = dataset_config.get("match_columns") or dataset_config["search_columns"]
    stats = {"dataset": dataset_name, "files_total": len(keys), "files_searched": 0,
             "files_pruned": 0, "files_skipped": [], "row_groups_scanned": 0, "rows_matched": 0}
    rows, errors = [], []
    if not _dataset_accepts(dataset_name, target):
        stats["skipped"] = "value does not belong to this dataset"
        return rows, stats, errors

    # whole-file pruning: the files are key ordered, so most can be dropped with
    # the global min/max taken from their footer alone.
    range_column = dataset_config.get("range_column")
    per_file = {}
    for key in keys:
        try:
            meta = _parquet_meta(fs, key)
        except Exception as exc:
            errors.append({"file": key, "error": str(exc)})
            continue
        bounds = None
        if range_column:
            names = _schema_names(meta)
            lower = {n.lower(): n for n in names}
            real = lower.get(range_column.lower())
            if real is not None:
                index = names.index(real)
                low = high = None
                for rg in range(meta.num_row_groups):
                    stats_obj = meta.row_group(rg).column(index).statistics
                    if not stats_obj or not stats_obj.has_min_max:
                        continue
                    pair = _stat_range(stats_obj)
                    if pair is None:
                        continue
                    low = pair[0] if low is None or pair[0] < low else low
                    high = pair[1] if high is None or pair[1] > high else high
                if low is not None and high is not None:
                    bounds = (low, high)
        per_file[key] = bounds

    futures = {}
    for key in keys:
        if key not in per_file:
            continue
        bounds = per_file[key]
        if bounds is not None and range_column and not _overlaps(bounds[0], bounds[1], target):
            stats["files_pruned"] += 1
            continue
        if bounds is None and not PARQUET_SCAN_UNINDEXED:
            stats["files_skipped"].append(key)
            continue
        prune_columns = [dataset_config["range_column"]] if dataset_config.get("range_column") else None
        futures[_PARQUET_TASK_POOL.submit(_search_parquet_file, fs, key, target, columns, prune_columns)] = key

    try:
        pq_iterator = concurrent.futures.as_completed(
            futures, timeout=PARQUET_BUDGET_SECONDS + 15)
        for future in pq_iterator:
            key = futures[future]
            try:
                matched, info = future.result()
            except Exception as exc:
                errors.append({"file": key, "error": str(exc)})
                continue
            stats["files_searched"] += 1
            stats["row_groups_scanned"] += info.get("row_groups_scanned", 0)
            if info.get("partial"):
                stats["partial"] = True
            for row in matched:
                row["source_file"] = key
                row["source_dataset"] = dataset_name
                row["source_type"] = "parquet"
                rows.append(row)
    except concurrent.futures.TimeoutError:
        for pending, key in futures.items():
            if pending.done():
                continue
            pending.cancel()
            errors.append({"file": key, "error": "timeout",
                           "detail": "file search exceeded its time budget"})
        stats["partial"] = True
    stats["rows_matched"] = len(rows)
    return rows, stats, errors


# ─────────────── v5.1: pincode & village search (parquet indexes) ───────────────
def _as_text(arr):
    import pyarrow as pa
    import pyarrow.compute as pc
    return pc.utf8_trim_whitespace(pc.cast(arr, pa.string()))


def _read_columns_for_groups(pf, meta, rgs, columns):
    """Read the given columns for several row groups in ONE pass, and remember
    each group's [start, end) offset inside the returned table."""
    table = pf.read_row_groups(list(rgs), columns=list(columns), use_threads=True)
    bounds, start = [], 0
    for rg in rgs:
        n = meta.row_group(rg).num_rows
        bounds.append((rg, start, start + n))
        start += n
    return table, bounds


def _group_positions(table, bounds, columns, matcher):
    """Boolean matcher -> {row_group: [positions...]} (positions relative to RG)."""
    import pyarrow.compute as pc
    mask = None
    for column in columns:
        if column not in table.column_names:
            continue
        try:
            m = matcher(table.column(column))
        except Exception:
            continue
        m = pc.fill_null(m, False)
        mask = m if mask is None else pc.or_(mask, m)
    if mask is None or not pc.any(mask).as_py():
        return {}
    indexes = pc.indices_nonzero(mask).to_pylist()
    out = {}
    for index in indexes:
        for rg, low, high in bounds:
            if low <= index < high:
                out.setdefault(rg, []).append(index - low)
                break
    return out


def _pincode_matcher(target: str):
    import pyarrow.compute as pc
    target = str(target).strip()
    target_digits = re.sub(r"\D", "", target)

    def matcher(arr):
        text = _as_text(arr)
        m = pc.equal(text, target)
        if target_digits and target_digits != target:
            m = pc.or_(m, pc.equal(text, target_digits))
        return m
    return matcher


def _village_matcher(village: str):
    import pyarrow.compute as pc
    parts = [re.escape(w) for w in re.split(r"\s+", village.strip().lower()) if w]
    pattern = r"\s*".join(parts) if parts else re.escape(village.strip())

    def matcher(arr):
        return pc.match_substring_regex(_as_text(arr), pattern, ignore_case=True)
    return matcher


def _ordered_candidate_groups(meta, column_name: str, target: str):
    """Row groups whose stats *really* cover the target first, then the ones with
    no usable stats (they might still hold the value). `None` = no such column."""
    names = _schema_names(meta)
    lower = {n.lower(): n for n in names}
    real = lower.get(str(column_name).lower())
    if real is None:
        return None
    index = names.index(real)
    strong, weak = [], []
    for rg in range(meta.num_row_groups):
        stats_obj = meta.row_group(rg).column(index).statistics
        if stats_obj is None or not stats_obj.has_min_max:
            weak.append(rg)
            continue
        bounds = _stat_range(stats_obj)
        if bounds is None:
            weak.append(rg)
            continue
        if _overlaps(bounds[0], bounds[1], target):
            # tightest [min, max] first: a group whose min == max == target is a
            # sure hit, a group spanning 0..999999 is a coin toss
            try:
                if isinstance(bounds[0], (int, float)) and isinstance(bounds[1], (int, float)):
                    span = float(bounds[1]) - float(bounds[0])
                else:
                    span = float(int(_digits(bounds[1]) or 0) - int(_digits(bounds[0]) or 0))
            except Exception:
                span = float("inf")
            strong.append((span, rg))
    strong.sort(key=lambda item: (item[0], item[1]))
    return [rg for _, rg in strong] + weak


def _search_pincode_dataset(fs, dataset_names, pincode: str, limit: int):
    """pincode column parquet index me hota hai (idx_phone / idx_aadhar), row-group
    statistics se pruning hoti hai — sirf wahi row groups padhe jate hain jinke
    [min, max] me ye pincode ho sakta hai."""
    started = time.perf_counter()
    deadline = started + PINCODE_BUDGET_SECONDS
    stats = {"mode": "pincode", "value": pincode, "datasets": list(dataset_names),
             "files_total": 0, "files_skipped": 0, "row_groups_candidate": 0,
             "row_groups_scanned": 0, "partial": False}
    rows, errors = [], []
    matcher = _pincode_matcher(pincode)

    for dataset_name in dataset_names:
        cfg = PARQUET_DATASETS.get(dataset_name)
        if not cfg:
            continue
        for object_key in cfg["keys"]:
            if len(rows) >= limit or time.monotonic() > deadline:
                stats["partial"] = True
                break
            stats["files_total"] += 1
            try:
                meta = _parquet_meta(fs, object_key)
            except Exception as exc:
                errors.append({"file": object_key, "error": str(exc)[:250]})
                continue
            names = _schema_names(meta)
            lower = {n.lower(): n for n in names}
            column = lower.get("pincode")
            if not column:
                stats["files_skipped"] += 1
                continue
            candidates = _ordered_candidate_groups(meta, "pincode", pincode)
            if candidates is None:
                stats["files_skipped"] += 1
                continue
            if not candidates:
                continue
            if len(candidates) > PINCODE_MAX_ROW_GROUPS:
                candidates = candidates[:PINCODE_MAX_ROW_GROUPS]
                stats["partial"] = True
            stats["row_groups_candidate"] += len(candidates)
            path = f"{BUCKET_NAME}/{object_key}"
            try:
                with fs.open(path, "rb") as handle:
                    import pyarrow.parquet as pq
                    pf = pq.ParquetFile(handle)
                    table, bounds = _read_columns_for_groups(pf, meta, candidates, [column])
            except Exception as exc:
                errors.append({"file": object_key, "error": str(exc)[:250]})
                continue
            stats["row_groups_scanned"] += len(candidates)
            pos_map = _group_positions(table, bounds, [column], matcher)
            for rg, positions in pos_map.items():
                if len(rows) >= limit or time.monotonic() > deadline:
                    stats["partial"] = True
                    break
                positions = positions[: max(0, limit - len(rows))]
                try:
                    matched = _read_rows_at(fs, object_key, rg, positions, deadline)
                except Exception as exc:
                    errors.append({"file": object_key, "row_group": rg, "error": str(exc)[:250]})
                    continue
                for row in matched:
                    row["_row_group"] = rg
                    row["source_file"] = object_key
                    row["source_dataset"] = dataset_name
                    row["source_type"] = "parquet"
                    rows.append(row)
    stats["rows_matched"] = len(rows)
    stats["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
    return rows[:limit], stats, errors


def _search_village_dataset(fs, dataset_names, village: str, limit: int,
                            pincode: str | None = None,
                            district: str | None = None,
                            state: str | None = None):
    """Village ka koi alag column nahi hai — naam `town` / `district` / `state`
    aur `address` text me hota hai. Pehle sasti columns (town/district/state) sab
    candidate row groups par padhi jati hain, phir thoda sa address column
    (VILLAGE_ADDRESS_ROW_GROUPS) — kyunki address ~40 MB per row group hota hai.
    """
    started = time.perf_counter()
    deadline = started + VILLAGE_BUDGET_SECONDS
    stats = {"mode": "village", "value": village, "datasets": list(dataset_names),
             "pincode": pincode, "district": district, "state": state,
             "files_total": 0, "files_skipped": 0, "row_groups_candidate": 0,
             "row_groups_scanned": 0, "address_row_groups_scanned": 0,
             "partial": False}
    rows, errors = [], []
    matcher = _village_matcher(village)

    for dataset_name in dataset_names:
        cfg = PARQUET_DATASETS.get(dataset_name)
        if not cfg:
            continue
        for object_key in cfg["keys"]:
            if len(rows) >= limit or time.monotonic() > deadline:
                stats["partial"] = True
                break
            stats["files_total"] += 1
            # per-file address budget: address ~40 MB per row group
            address_budget = [VILLAGE_ADDRESS_ROW_GROUPS]
            try:
                meta = _parquet_meta(fs, object_key)
            except Exception as exc:
                errors.append({"file": object_key, "error": str(exc)[:250]})
                continue
            names = _schema_names(meta)
            lower = {n.lower(): n for n in names}
            cheap_cols = [lower[c] for c in ("town", "district", "state") if c in lower]
            address_col = lower.get("address")
            if not cheap_cols and not address_col:
                stats["files_skipped"] += 1
                continue

            # candidate pruning: pincode / district / state ke stats se
            candidates = None
            for prune_col, prune_val in (("pincode", pincode), ("district", district), ("state", state)):
                if prune_val and prune_col in lower:
                    candidates = _ordered_candidate_groups(meta, prune_col, str(prune_val).strip())
                    break
            if candidates is None:
                candidates = list(range(meta.num_row_groups))
            if not candidates:
                continue
            if len(candidates) > VILLAGE_MAX_ROW_GROUPS:
                candidates = candidates[:VILLAGE_MAX_ROW_GROUPS]
                stats["partial"] = True
            stats["row_groups_candidate"] += len(candidates)
            path = f"{BUCKET_NAME}/{object_key}"

            try:
                with fs.open(path, "rb") as handle:
                    import pyarrow.parquet as pq
                    pf = pq.ParquetFile(handle)
                    pos_map = {}
                    if cheap_cols:
                        table, bounds = _read_columns_for_groups(pf, meta, candidates, cheap_cols)
                        pos_map = _group_positions(table, bounds, cheap_cols, matcher)
                    stats["row_groups_scanned"] += len(candidates)
                    if address_col and address_budget[0] > 0:
                        left = [rg for rg in candidates if rg not in pos_map]
                        left = left[: address_budget[0]]
                        if left:
                            address_budget[0] -= len(left)
                            stats["address_row_groups_scanned"] += len(left)
                            table, bounds = _read_columns_for_groups(pf, meta, left, [address_col])
                            pos_map.update(_group_positions(table, bounds, [address_col], matcher))
            except Exception as exc:
                errors.append({"file": object_key, "error": str(exc)[:250]})
                continue

            for rg, positions in pos_map.items():
                if len(rows) >= limit or time.monotonic() > deadline:
                    stats["partial"] = True
                    break
                positions = positions[: max(0, limit - len(rows))]
                try:
                    matched = _read_rows_at(fs, object_key, rg, positions, deadline)
                except Exception as exc:
                    errors.append({"file": object_key, "row_group": rg, "error": str(exc)[:250]})
                    continue
                for row in matched:
                    row["_row_group"] = rg
                    row["source_file"] = object_key
                    row["source_dataset"] = dataset_name
                    row["source_type"] = "parquet"
                    rows.append(row)
    stats["rows_matched"] = len(rows)
    stats["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
    return rows[:limit], stats, errors


def _parquet_file_info(fs, object_key: str, client=None):
    import pyarrow.parquet as pq
    path = f"{BUCKET_NAME}/{object_key}"
    with fs.open(path, "rb") as handle:
        meta = pq.ParquetFile(handle).metadata
        schema = [{"name": meta.schema.column(i).name,
                   "type": str(meta.schema.column(i).physical_type)} for i in range(meta.num_columns)]
        info = {"key": object_key, "num_rows": meta.num_rows,
                "num_row_groups": meta.num_row_groups, "columns": schema}
    if client is not None:
        try:
            head = client.head_object(Bucket=BUCKET_NAME, Key=object_key)
            info["size_bytes"] = head.get("ContentLength")
            if head.get("LastModified"):
                info["last_modified"] = head["LastModified"].isoformat()
        except Exception:
            pass
    return info


def _strict_aadhar_filter(rows: list, target: str) -> list:
    """Sirf wahi rows jo *is* aadhar se match karti hain.

    v5.0 me sirf ID_FIELD_NAMES (id / aadhar / aadhar_number ...) dekhe jate the,
    isliye parquet ka `aadharNumber` (camelCase) kabhi match nahi hota tha aur
    saari parquet rows chup-chaap gir jaati thi. Ab normalized key compare hota hai.
    """
    out = []
    target_digits = re.sub(r"\D", "", target)
    if not target_digits:
        return out
    for r in rows:
        if any(v == target_digits for v in _row_id_values(r)):
            out.append(r)
    return out


# ─────────────────────────── RESULT CACHE ───────────────────────────
_RESULT_CACHE: "OrderedDict[str, tuple[float, dict]]" = OrderedDict()
_RESULT_CACHE_LOCK = threading.Lock()


def _result_cache_get(key: str):
    if RESULT_CACHE_TTL <= 0:
        return None
    now = time.monotonic()
    with _RESULT_CACHE_LOCK:
        hit = _RESULT_CACHE.get(key)
        if not hit:
            return None
        if now - hit[0] > RESULT_CACHE_TTL:
            _RESULT_CACHE.pop(key, None)
            return None
        _RESULT_CACHE.move_to_end(key)
        return hit[1]


def _result_cache_put(key: str, payload: dict):
    if RESULT_CACHE_TTL <= 0:
        return
    with _RESULT_CACHE_LOCK:
        _RESULT_CACHE[key] = (time.monotonic(), payload)
        _RESULT_CACHE.move_to_end(key)
        while len(_RESULT_CACHE) > RESULT_CACHE_LIMIT:
            _RESULT_CACHE.popitem(last=False)


def _cache_key(request: Request) -> str:
    params = "&".join(f"{k}={v}" for k, v in sorted(request.query_params.items()))
    return f"{request.url.path}?{params}"


def _respond(request: Request, response: Response, payload: dict):
    key = _cache_key(request)
    started = time.perf_counter()
    # A failed page read is not "no records found". Report it as an upstream error
    # and keep it out of the cache, so the caller retries instead of believing the
    # record does not exist.
    if payload.get("errors") and not payload.get("data"):
        # A timeout is not a storage outage: the query was simply too broad to
        # finish inside its budget. Answer 200 with an explicit timeout status so
        # clients can tell the two apart (and so a demo of the API doesn't look
        # like the backend is down).
        errs = payload["errors"]
        if errs and all(isinstance(e, dict) and e.get("error") == "timeout" for e in errs):
            payload["status"] = "timeout"
            payload["success"] = False
            payload["message"] = (
                "Query exceeded its time budget. Try a narrower value or the "
                "dedicated /db/lookup-* endpoint for this source.")
            response.status_code = 200
            response.headers["X-Cache"] = "BYPASS"
            return payload
        payload["status"] = "error"
        payload["success"] = False
        payload["message"] = "Storage temporarily unavailable, please retry"
        response.status_code = 502
        response.headers["Retry-After"] = "2"
        response.headers["X-Cache"] = "BYPASS"
        return payload
    cached = _result_cache_get(key)
    if cached is not None:
        out = dict(cached)
        out["cached"] = True
        out["served_ms"] = round((time.perf_counter() - started) * 1000, 2)
        response.headers["X-Cache"] = "HIT"
        return out
    payload["cached"] = False
    _result_cache_put(key, payload)
    response.headers["X-Cache"] = "MISS"
    return payload


def _by_source(rows: list):
    grouped = {}
    for row in rows:
        src = (row.get("source_db") or row.get("source_dataset") or row.get("source_file") or "unknown")
        grouped.setdefault(src, []).append(row)
    return {s: len(r) for s, r in grouped.items()}


# ─────────────────────────── APP ───────────────────────────
lifespan_state = {}


def _prewarm():
    """Populate caches in the background so the first real request is not slow."""
    started = time.perf_counter()
    try:
        client = s3_client()
        fs = _s3fs_filesystem()
        # 1. storage reachable + connection pool warm
        futures = [_IO_POOL.submit(client.head_object, Bucket=BUCKET_NAME, Key=cfg["object_key"])
                   for cfg in SQLITE_DATABASES.values()]
        for future in futures:
            try:
                future.result()
            except Exception as exc:
                logger.warning("prewarm head failed: %s", exc)
        # 2. SQLite schema + db context (both databases in parallel)
        context_futures = [_IO_POOL.submit(_db_context_cached, client, name, cfg)
                           for name, cfg in SQLITE_DATABASES.items()]
        for future in context_futures:
            try:
                future.result()
            except Exception as exc:
                logger.warning("prewarm db context failed: %s", exc)
        # 3. parquet footers (cheap, enables instant row-group pruning)
        for config in PARQUET_DATASETS.values():
            for key in config["keys"]:
                _PARQUET_POOL.submit(_safe_parquet_meta, fs, key)
        logger.info("prewarm done in %.2fs", time.perf_counter() - started)
    except Exception as exc:                     # never block startup
        logger.warning("prewarm skipped: %s", exc)


def _safe_parquet_meta(fs, key):
    try:
        _parquet_meta(fs, key)
    except Exception as exc:
        logger.warning("parquet meta %s failed: %s", key, exc)


def _keepalive_loop():
    while True:
        time.sleep(max(60, KEEPALIVE_INTERVAL))
        try:
            client = s3_client()
            client.head_object(Bucket=BUCKET_NAME, Key=OBJECT_KEY)
            for name, cfg in SQLITE_DATABASES.items():
                try:
                    _db_context_cached(client, name, cfg)
                except Exception:
                    pass
        except Exception as exc:
            logger.debug("keepalive failed: %s", exc)


from contextlib import asynccontextmanager


@asynccontextmanager
async def lifespan(app: FastAPI):
    if PREWARM_ON_START:
        threading.Thread(target=_prewarm, name="prewarm", daemon=True).start()
    threading.Thread(target=_keepalive_loop, name="keepalive", daemon=True).start()
    yield


app = FastAPI(
    title="AllIndiaDB Bucket API",
    description="Private, read-only multi-source lookup API (SQLite + Parquet) — pruned row groups, batched page reads.",
    version="5.1.0",
    lifespan=lifespan,
    default_response_class=_DefaultResponse,
)
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=5)


@app.get("/")
def home():
    return {
        "name": "AllIndiaDB Bucket API",
        "version": "5.1.0",
        "mode": "render optimised: shared client, batched page reads, row-group pruning, result cache",
        "bucket": BUCKET_NAME,
        "sqlite_databases": list(SQLITE_DATABASES.keys()),
        "parquet_datasets": {k: v["keys"] for k, v in PARQUET_DATASETS.items()},
        "endpoints": {
            "dashboard": "/dashboard", "docs": "/docs", "health": "/health", "ping": "/ping",
            "lookup": "/db/lookup?number=9876543210  (number + alt + alt-only — SAB ek hi response me)",
            "lookup_aadhar_records": "/db/lookup-aadhar-records?aadhar=123456789012  (id + aadhar unified, strict same-aadhar + matched numbers, no alt)",
            "lookup_full": "/db/lookup-full?number=9876543210  (number/alt/aadhar/email graph)",
            "lookup_email": "/db/lookup-email?email=x@y.com  (parquet + sqlite email index)",
            "lookup_pincode": "/db/lookup-pincode?pincode=110001  (pincode se saare records)",
            "lookup_village": "/db/lookup-village?village=rampur&district=&state=&pincode=  (village search)",
            "lookup_all": "/db/lookup-all?value=X  (EVERYTHING — type=auto|number|aadhar|email|pincode|village)",
            "parquet_list": "/db/parquet/list",
        },
        "auth": "All /db/* require X-API-Key header",
    }


@app.get("/ping")
def ping():
    return {"pong": True, "ts": time.time()}


@app.get("/health")
def health():
    cache_stats = {}
    with _PAGE_CACHE_LOCK:
        cache_stats["page_cache_pages"] = len(_PAGE_CACHE)
        cache_stats["page_cache_mb"] = round(_PAGE_CACHE_BYTES / 1048576, 1)
    with _RESULT_CACHE_LOCK:
        cache_stats["result_cache_entries"] = len(_RESULT_CACHE)
    return {
        "status": "ok", "version": "5.1.0", "bucket": BUCKET_NAME,
        "sqlite_databases": list(SQLITE_DATABASES.keys()),
        "parquet_datasets": list(PARQUET_DATASETS.keys()),
        "cache": cache_stats,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


# ─── DEMO ───
_DEMO_ROWS = [
    {"name": "Demo Kumar", "mobile": "9876543210", "id": "111122223333",
     "alt_number": "9876500001", "address": "12 Demo Street, Demo Nagar",
     "district": "Demo District", "state": "Demo State", "pincode": "000000"},
    {"name": "Sample Devi", "mobile": "9876543211", "id": "444455556666",
     "alt_number": "9876500002", "address": "9 Sample Road, Sample Town",
     "district": "Sample District", "state": "Sample State", "pincode": "000001"},
]


@app.get("/demo/lookup")
def demo_lookup(number: str):
    rows = [row for row in _DEMO_ROWS if row["mobile"] == number.strip() or row["id"] == number.strip()]
    return {"status": "success" if rows else "not_found", "demo": True,
            "message": "Fictional demo rows — no real data", "count": len(rows), "data": rows}


# ─── STORAGE / STATUS ───
@app.get("/db/inspect")
def db_inspect(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    client = s3_client()
    started = time.perf_counter()
    response = client.head_object(Bucket=BUCKET_NAME, Key=OBJECT_KEY)
    return {
        "bucket": BUCKET_NAME, "object_key": OBJECT_KEY,
        "size_bytes": response.get("ContentLength"),
        "last_modified": response["LastModified"].isoformat() if response.get("LastModified") else None,
        "latency_ms": round((time.perf_counter() - started) * 1000, 2),
    }


@app.get("/db/status")
def db_status(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    client = s3_client()
    out = {}
    for name, cfg in SQLITE_DATABASES.items():
        entry = {"object_key": cfg["object_key"]}
        try:
            head = client.head_object(Bucket=BUCKET_NAME, Key=cfg["object_key"])
            entry["size_bytes"] = head.get("ContentLength")
            entry["reachable"] = True
        except Exception as exc:
            entry["reachable"] = False
            entry["error"] = str(exc)
        try:
            ctx = _db_context_cached(client, name, cfg)
            entry["table_root"] = ctx["table_root"]
            entry["index_root"] = ctx["index_root"]
            entry["columns"] = ctx["column_names"]
        except Exception as exc:
            entry["schema_error"] = str(exc)
        out[name] = entry
    return {"status": "ok", "databases": out}


@app.get("/db/info")
def db_info(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    client = s3_client()
    out = {}
    for name, cfg in SQLITE_DATABASES.items():
        try:
            ctx = _db_context_cached(client, name, cfg)
            out[name] = {
                "object_key": cfg["object_key"],
                "columns": ctx["column_names"],
                "table_root_page": ctx["table_root"],
                "mobile_index_root": ctx["index_root"],
                "alternate_indexes": [col for col, _ in ctx["alt_indexes"]],
                "indexes": [{"name": o["name"], "root_page": o["root_page"]}
                            for o in ctx["objects"] if o["type"] == "index"],
            }
        except Exception as exc:
            out[name] = {"error": str(exc)}
    return {"databases": out}


@app.get("/db/monitor")
def db_monitor(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    client = s3_client()
    started = time.perf_counter()
    code = None
    try:
        head = client.head_object(Bucket=BUCKET_NAME, Key=OBJECT_KEY)
        found = True
    except Exception as exc:  # noqa: BLE001 - network errors are not ClientError
        head = {}
        found = False
        code = getattr(exc, "response", {}).get("Error", {}).get("Code") if hasattr(exc, "response") else type(exc).__name__
        code = code or type(exc).__name__
    with _PAGE_CACHE_LOCK:
        page_pages = len(_PAGE_CACHE)
        page_mb = round(_PAGE_CACHE_BYTES / 1048576, 1)
    with _RESULT_CACHE_LOCK:
        result_entries = len(_RESULT_CACHE)
    with _PARQUET_META_LOCK:
        meta_entries = len(_PARQUET_META_CACHE)
    return {
        "object_found": found, "bucket": BUCKET_NAME, "object_key": OBJECT_KEY,
        "size_bytes": head.get("ContentLength"),
        "last_modified": head["LastModified"].isoformat() if head.get("LastModified") else None,
        "provider_code": code,
        "request_latency_ms": round((time.perf_counter() - started) * 1000, 2),
        "cache": {"pages": page_pages, "page_mb": page_mb,
                  "result_entries": result_entries, "parquet_footers": meta_entries},
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/db/parquet/list")
def parquet_list(x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    fs = _s3fs_filesystem()
    out = {}
    for name, cfg in PARQUET_DATASETS.items():
        entries = []
        for key in cfg["keys"]:
            try:
                entries.append(_parquet_file_info(fs, key))
            except Exception as exc:
                entries.append({"key": key, "error": str(exc)})
        out[name] = entries
    return {"datasets": out}


# ─── ENDPOINT 1: UNIFIED NUMBER + ALT + ALT-ONLY ───
@app.get("/db/lookup")
def db_lookup(request: Request, response: Response, number: str,
              x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    target = number.strip()
    if not target or len(target) > 32 or not target.isdigit():
        raise HTTPException(status_code=400, detail="Enter a numeric value up to 32 digits")
    started = time.perf_counter()
    client = s3_client()
    try:
        rows, errors, stats_all = _run_sqlite_workers(client, _worker_primary, target)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Lookup failed: {exc}")
    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    payload = {
        "status": "success" if rows else "not_found",
        "success": bool(rows),
        "message": ("Records found (number + alt + alt-only unified)"
                    if rows else "No records found"),
        "mode": "number_alt_unified",
        "note": "number, alt aur alt-only — teeno ek hi /db/lookup me merged",
        "count": len(rows),
        "sources": _by_source(rows),
        "errors": errors, "stats": stats_all, "latency_ms": elapsed_ms,
        "data": rows,
    }
    return _respond(request, response, payload)


# ─── ENDPOINT 4: UNIFIED ID / AADHAR (STRICT, NO ALT) ───
def _normalize_id_target(raw: str) -> str:
    cleaned = raw.strip()
    if re.fullmatch(r"[\d\s\-]+", cleaned):
        return re.sub(r"\D", "", cleaned)
    return re.sub(r"\s+", "", cleaned)


def _stats_are_partial(stats_all: dict) -> bool:
    return any(
        isinstance(s, dict) and (
            s.get("partial") or s.get("truncated")
            or s.get("rowids_capped") or s.get("rows_capped")
        )
        for s in stats_all.values()
    )


_PRIMARY_PHONE_KEY_NORM = {"mobile", "phonenumber", "phone", "mobilenumber"}


def _extract_primary_numbers(rows: list) -> list[str]:
    """Extract unique primary phone numbers from matched rows (NEVER alt/otherNumber)."""
    seen, out = set(), []
    for row in rows:
        for key, value in row.items():
            if key.startswith("_") or value is None:
                continue
            if _norm_key(key) not in _PRIMARY_PHONE_KEY_NORM:
                continue
            digits = _digits(value)
            if 7 <= len(digits) <= 15 and digits not in seen:
                seen.add(digits)
                out.append(digits)
    return out


def _worker_primary_strict_for_aadhar(client, db_name: str, cfg: dict,
                                      numbers: list[str], target: str, deadline: float):
    """Look up primary mobile numbers in SQLite (NO alt index) and keep ONLY rows
    whose own Aadhar/ID matches `target`."""
    ctx = _db_context_cached(client, db_name, cfg)
    stats = _new_stats(db_name, "aadhar_primary_numbers")
    stats["_deadline"] = deadline
    matched = []
    if not numbers or ctx.get("index_root") is None:
        return matched, stats

    def _one(num: str):
        if _deadline_hit(stats):
            stats["truncated"] = True
            return []
        found = _primary_only_in_ctx(client, ctx, num, stats)
        kept = _strict_aadhar_filter(found, target)
        for r in kept:
            r["_matched_number"] = num
        return kept

    futures = {_ALT_POOL.submit(_one, num): num for num in numbers}
    remaining = max(1.0, deadline - time.monotonic())
    try:
        for future in concurrent.futures.as_completed(futures, timeout=remaining):
            try:
                matched.extend(future.result())
            except Exception as exc:
                stats.setdefault("errors", []).append(str(exc)[:200])
    except concurrent.futures.TimeoutError:
        stats["truncated"] = True
        for pending in futures:
            if not pending.done():
                pending.cancel()
    stats["numbers_queried"] = len(numbers)
    stats["rows_matched"] = len(matched)
    stats.pop("_deadline", None)
    return matched, stats


def _collect_strict_aadhar_records(client, fs, target: str):
    """Fetch every record strictly matching `target` Aadhar/ID across SQLite + Parquet,
    then also fetch full records for every primary phone number found on those matches
    (still strictly filtered to the SAME `target` Aadhar — NO alt index, NO alt_data,
    NO otherNumber, NO records with a different/missing Aadhar).
    """
    deadline = time.monotonic() + max(SQLITE_BUDGET_SECONDS, AADHAR_BUDGET_SECONDS)
    results, errors, stats_all = [], [], {}

    sqlite_future = _TASK_POOL.submit(_run_sqlite_workers, client, _worker_aadhar_strict, target)
    parquet_future = _TASK_POOL.submit(
        _lookup_in_parquet_dataset, fs, "idx_aadhar", PARQUET_DATASETS["idx_aadhar"], target)

    try:
        sql_rows, sql_errors, sql_stats = sqlite_future.result(
            timeout=max(1.0, deadline - time.monotonic()) + 25)
        results.extend(_strict_aadhar_filter(sql_rows, target))
        errors.extend(sql_errors)
        stats_all.update(sql_stats)
    except Exception as exc:
        errors.append({"source": "sqlite", "type": "sqlite", "error": str(exc)})
    try:
        pq_rows, pq_stats, pq_errors = parquet_future.result(
            timeout=max(1.0, max(PARQUET_BUDGET_SECONDS, AADHAR_BUDGET_SECONDS)) + 20)
        pq_rows = _strict_aadhar_filter(pq_rows, target)
        results.extend(pq_rows)
        stats_all["parquet:idx_aadhar"] = pq_stats
        if pq_errors:
            errors.extend([{"source": "parquet:idx_aadhar", "type": "parquet", **e} for e in pq_errors])
    except Exception as exc:
        errors.append({"source": "parquet:idx_aadhar", "type": "parquet", "error": str(exc)})

    # Deduplicate direct Aadhar matches across SQLite and Parquet
    seen, unique = set(), []
    for row in results:
        key = _aadhar_row_key(row)
        if key in seen:
            continue
        seen.add(key)
        row["matched_by"] = "aadhar"
        row["matched_value"] = target
        unique.append(row)

    # Step 2: Follow ONLY primary phone numbers (mobile/phoneNumber) from those
    # matched Aadhar records, and keep ONLY records whose own Aadhar ALSO matches `target`.
    visited_numbers = set()
    pq_numbers_queried = 0
    num_stats = {
        "numbers_found": 0,
        "numbers_queried_sqlite": 0,
        "numbers_queried_parquet": 0,
        "rows_added": 0,
        "truncated": False,
    }
    phone_pq_cfg = {
        **PARQUET_DATASETS["idx_phone"],
        "match_columns": ["phoneNumber"],
    }
    pending_numbers = _extract_primary_numbers(unique)

    while pending_numbers:
        if time.monotonic() >= deadline or len(visited_numbers) >= MAX_AADHAR_NUMBER_LOOKUPS:
            num_stats["truncated"] = True
            break
        remaining_slots = MAX_AADHAR_NUMBER_LOOKUPS - len(visited_numbers)
        batch = []
        for num in pending_numbers:
            if num in visited_numbers:
                continue
            visited_numbers.add(num)
            batch.append(num)
            if len(batch) >= remaining_slots:
                break
        pending_numbers = [n for n in pending_numbers if n not in visited_numbers]
        if not batch:
            break

        num_stats["numbers_queried_sqlite"] += len(batch)
        futures = {}
        for db_name, cfg in SQLITE_DATABASES.items():
            futures[_TASK_POOL.submit(
                _worker_primary_strict_for_aadhar, client, db_name, cfg, batch, target, deadline
            )] = ("sqlite", db_name, None)

        pq_slots = max(0, MAX_AADHAR_PHONE_PARQUET_LOOKUPS - pq_numbers_queried)
        pq_batch = batch[:pq_slots]
        pq_numbers_queried += len(pq_batch)
        num_stats["numbers_queried_parquet"] += len(pq_batch)
        if len(batch) > len(pq_batch):
            num_stats["truncated"] = True
        for num in pq_batch:
            futures[_TASK_POOL.submit(
                _lookup_in_parquet_dataset, fs, "idx_phone", phone_pq_cfg, num
            )] = ("parquet", "idx_phone", num)

        wait_timeout = max(1.0, deadline - time.monotonic())
        done, not_done = concurrent.futures.wait(futures, timeout=wait_timeout)
        if not_done:
            num_stats["truncated"] = True
            for pending in not_done:
                pending.cancel()

        fresh_rows = []
        for future in done:
            kind_tag, name, src_num = futures[future]
            try:
                res = future.result()
            except Exception as exc:
                num_stats.setdefault("errors", []).append(
                    {"source": f"{kind_tag}:{name}", "error": str(exc)[:200]})
                continue
            if kind_tag == "sqlite":
                rows, st = res
                if st.get("truncated"):
                    num_stats["truncated"] = True
                for row in rows:
                    matched_num = row.pop("_matched_number", None) or target
                    key = _aadhar_row_key(row)
                    if key in seen:
                        continue
                    seen.add(key)
                    row["matched_by"] = "number_same_aadhar"
                    row["matched_value"] = matched_num
                    row["matched_aadhar"] = target
                    unique.append(row)
                    fresh_rows.append(row)
                    num_stats["rows_added"] += 1
            else:
                rows, st, pq_errs = res
                if st.get("partial"):
                    num_stats["truncated"] = True
                if pq_errs:
                    num_stats.setdefault("errors", []).extend(
                        [{"source": "parquet:idx_phone", "number": src_num, **e} for e in pq_errs])
                for row in _strict_aadhar_filter(rows, target):
                    key = _aadhar_row_key(row)
                    if key in seen:
                        continue
                    seen.add(key)
                    row["matched_by"] = "number_same_aadhar"
                    row["matched_value"] = src_num
                    row["matched_aadhar"] = target
                    unique.append(row)
                    fresh_rows.append(row)
                    num_stats["rows_added"] += 1

        if fresh_rows:
            for num in _extract_primary_numbers(fresh_rows):
                if num not in visited_numbers and num not in pending_numbers:
                    pending_numbers.append(num)

    matched_numbers = _extract_primary_numbers(unique)
    num_stats["numbers_found"] = len(matched_numbers)
    stats_all["number_lookup"] = num_stats
    return unique, errors, stats_all, matched_numbers


def _match_counts(rows: list) -> dict:
    counts = {}
    for row in rows:
        label = row.get("matched_by") or "aadhar"
        counts[label] = counts.get(label, 0) + 1
    return counts


# ─── ENDPOINT 4: UNIFIED ID + AADHAR (STRICT, SAME AADHAR ONLY, NO ALT) ───
@app.get("/db/lookup-aadhar-records")
def db_lookup_aadhar_records(request: Request, response: Response,
                             aadhar: str | None = None,
                             id: str | None = None,
                             limit: int | None = None,
                             x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    raw = aadhar if (aadhar is not None and aadhar.strip()) else id
    if not raw:
        raise HTTPException(status_code=400, detail="Enter a valid aadhar or id query parameter")
    target = _normalize_id_target(raw)
    if not target or len(target) > 32:
        raise HTTPException(status_code=400, detail="Enter a valid Aadhar/ID up to 32 characters")
    row_limit = MAX_AADHAR_ROWS
    if limit and limit > 0:
        row_limit = min(int(limit), MAX_AADHAR_ROWS)
    started = time.perf_counter()
    client = s3_client()
    fs = _s3fs_filesystem()
    unique, errors, stats_all, matched_numbers = _collect_strict_aadhar_records(client, fs, target)
    total_found = len(unique)
    data = unique[:row_limit]

    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    payload = {
        "status": "success" if data else "not_found",
        "success": bool(data),
        "message": ("All records matched for this Aadhar/ID and its primary numbers (same Aadhar only, no alt)"
                    if data else "No records found"),
        "mode": "aadhar_strict_all",
        "count": len(data), "total_matched": total_found,
        "matched_numbers_count": len(matched_numbers),
        "matched_numbers": matched_numbers,
        "partial": bool(total_found > len(data) or _stats_are_partial(stats_all)),
        "search_value": target,
        "matched_by": "aadhar",
        "by_match": _match_counts(data),
        "sources": _by_source(data),
        "errors": errors, "stats": stats_all, "latency_ms": elapsed_ms,
        "data": data,
    }
    return _respond(request, response, payload)


# ─── ENDPOINT 6: FULL RECURSIVE ───
@app.get("/db/lookup-full")
def db_lookup_full(request: Request, response: Response, number: str,
                   x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    target = number.strip()
    if not target or len(target) > 32 or not target.isdigit():
        raise HTTPException(status_code=400, detail="Enter a numeric value up to 32 digits")
    started = time.perf_counter()
    client = s3_client()
    try:
        rows, errors, stats_all = _run_sqlite_workers(client, _worker_full, target)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Full lookup failed: {exc}")
    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    payload = {
        "status": "success" if rows else "not_found",
        "success": bool(rows),
        "message": "Records found (full recursive)" if rows else "No records found",
        "mode": "full_recursive",
        "count": len(rows),
        "sources": _by_source(rows),
        "errors": errors, "stats": stats_all, "latency_ms": elapsed_ms,
        "data": rows,
    }
    return _respond(request, response, payload)


# ─── ENDPOINT 7: EMAIL ───
@app.get("/db/lookup-email")
def db_lookup_email(request: Request, response: Response, email: str,
                    x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    target = email.strip().lower()
    if not target or len(target) > 254:
        raise HTTPException(status_code=400, detail="Enter a valid email or value")
    started = time.perf_counter()
    fs = _s3fs_filesystem()
    client = s3_client()
    rows, stats, errs = [], {"parquet": {}, "sqlite": {}}, []

    parquet_future = _PARQUET_POOL.submit(
        _lookup_in_parquet_dataset, fs, "userdata_email",
        PARQUET_DATASETS["userdata_email"], target)
    sqlite_future = _IO_POOL.submit(_run_sqlite_workers, client, _worker_email, target)

    try:
        pq_rows, pq_stats, pq_errs = parquet_future.result(timeout=PARQUET_BUDGET_SECONDS + 20)
        rows.extend(pq_rows)
        stats["parquet"]["userdata_email"] = pq_stats
        if pq_errs:
            errs.extend([{"source": "parquet:userdata_email", "type": "parquet", **e} for e in pq_errs])
    except Exception as exc:
        errs.append({"source": "parquet:userdata_email", "type": "parquet", "error": str(exc)})
    try:
        sql_rows, sql_errs, sql_stats = sqlite_future.result(
            timeout=max(SQLITE_BUDGET_SECONDS, AADHAR_BUDGET_SECONDS) + 20)
        rows.extend(sql_rows)
        stats["sqlite"] = sql_stats
        errs.extend(sql_errs)
    except Exception as exc:
        errs.append({"source": "sqlite", "type": "sqlite", "error": str(exc)})

    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    payload = {
        "status": "success" if rows else "not_found",
        "success": bool(rows),
        "message": "Records found (parquet + sqlite email index)" if rows else "No records found",
        "mode": "email",
        "count": len(rows), "search_type": "email", "search_value": target,
        "sources": _by_source(rows),
        "stats": stats, "errors": errs, "latency_ms": elapsed_ms, "data": rows,
    }
    return _respond(request, response, payload)


# ─── ENDPOINT 8: UNIVERSAL ───
@app.get("/db/lookup-all")
def db_lookup_all(request: Request, response: Response, value: str,
                  type: str | None = None,
                  pincode: str | None = None,
                  district: str | None = None,
                  state: str | None = None,
                  limit: int | None = None,
                  x_api_key: str | None = Header(default=None)):
    """EVERYTHING — ek value se poora graph.

    number / alt / aadhar / email / pincode / village — jo bhi do:
      * number ya alt  -> us number ke records + alt number ke records + unke aadhar ke saare records
      * aadhar         -> us aadhar ke saare matching records + unke number / alt / email
      * email          -> email ke records + unke number / alt / aadhar
      * pincode        -> us pincode ke records
      * village        -> us village ke records
    """
    require_api_key(x_api_key)
    target = value.strip()
    if not target or len(target) > 254:
        raise HTTPException(status_code=400, detail="Invalid search value")
    kind = (type or "auto").strip().lower()
    if kind == "auto":
        if "@" in target:
            kind = "email"
        elif target.isdigit():
            kind = "number"
        else:
            kind = "village"

    started = time.perf_counter()
    client = s3_client()
    fs = _s3fs_filesystem()

    # When caller explicitly asks for type=aadhar / aadhaar / id, return ONLY
    # records strictly matching that Aadhar/ID — no alt, no phone/email graph.
    if kind in ("aadhar", "aadhaar", "id"):
        norm_target = _normalize_id_target(target)
        if not norm_target or len(norm_target) > 32:
            raise HTTPException(status_code=400, detail="Enter a valid Aadhar/ID up to 32 characters")
        row_limit = MAX_AADHAR_ROWS
        if limit and limit > 0:
            row_limit = min(int(limit), MAX_AADHAR_ROWS)
        unique, errors, stats_all, matched_numbers = _collect_strict_aadhar_records(client, fs, norm_target)
        total_found = len(unique)
        data = unique[:row_limit]
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        payload = {
            "status": "success" if data else "not_found",
            "success": bool(data),
            "message": ("All records matched for this Aadhar/ID and its primary numbers (same Aadhar only, no alt)"
                        if data else "No records found"),
            "mode": "aadhar_strict_all",
            "detected_type": "aadhar",
            "count": len(data), "total_matched": total_found,
            "matched_numbers_count": len(matched_numbers),
            "matched_numbers": matched_numbers,
            "search_value": norm_target,
            "by_match": _match_counts(data),
            "partial": bool(total_found > len(data) or _stats_are_partial(stats_all)),
            "timed_out": sorted(e["source"] for e in errors if e.get("error") == "timeout"),
            "sources": _by_source(data),
            "errors": errors, "stats": stats_all, "latency_ms": elapsed_ms,
            "data": data,
        }
        return _respond(request, response, payload)

    results, errors, stats_all = [], [], {}
    want_pincode = kind == "pincode" or (kind in ("number", "auto") and target.isdigit()
                                         and 4 <= len(target) <= 9)
    want_village = kind == "village"
    want_pincode = want_pincode or (kind == "village" and bool(pincode))

    futures = {}
    for name, cfg in SQLITE_DATABASES.items():
        futures[_TASK_POOL.submit(_universal_sqlite_worker, client, name, cfg, target)] = ("sqlite", name)
    for ds_name, ds_cfg in PARQUET_DATASETS.items():
        futures[_TASK_POOL.submit(_lookup_in_parquet_dataset, fs, ds_name, ds_cfg, target)] = ("parquet", ds_name)
    if want_pincode:
        futures[_TASK_POOL.submit(
            _search_pincode_dataset, fs, PINCODE_DATASETS, target,
            PINCODE_ROW_LIMIT if not limit else min(int(limit), PINCODE_ROW_LIMIT))] = ("pincode", "pincode")
    if want_village:
        futures[_TASK_POOL.submit(
            _search_village_dataset, fs, VILLAGE_DATASETS, target,
            VILLAGE_ROW_LIMIT if not limit else min(int(limit), VILLAGE_ROW_LIMIT),
            pincode, district, state)] = ("village", "village")

    # Never hang: take whatever finished inside the global budget, cancel the rest.
    done, pending = concurrent.futures.wait(futures, timeout=LOOKUP_ALL_BUDGET_SECONDS)
    for future in pending:
        kind_tag, name = futures[future]
        future.cancel()
        errors.append({
            "source": f"{kind_tag}:{name}",
            "type": kind_tag,
            "error": "timeout",
            "detail": f"exceeded {LOOKUP_ALL_BUDGET_SECONDS:.0f}s budget — narrow the query "
                      f"or hit the dedicated /db/lookup-* endpoint for this source",
        })

    for future in done:
        kind_tag, name = futures[future]
        key = f"{kind_tag}:{name}"
        try:
            res = future.result()
        except Exception as exc:
            errors.append({"source": key, "type": kind_tag, "error": str(exc)})
            continue
        if kind_tag == "sqlite":
            rows, stats = res
            results.extend(rows)
            stats_all[key] = stats
        elif kind_tag == "parquet":
            rows, stats, errs = res
            _annotate_match(rows, target, overwrite=False)
            for row in rows:
                row.setdefault("matched_value", target)
            results.extend(rows)
            stats_all[key] = stats
            if errs:
                errors.extend([{"source": key, "type": "parquet", **e} for e in errs])
        else:                                            # pincode / village
            rows, stats, errs = res
            results.extend(rows)
            stats_all[key] = stats
            if errs:
                errors.extend([{"source": key, "type": kind_tag, **e} for e in errs])

    # de-duplicate across sources, keep every distinct record
    seen, unique = set(), []
    for row in results:
        ident = _row_identity(row)
        if ident in seen:
            continue
        seen.add(ident)
        unique.append(row)

    by_match = {}
    for row in unique:
        label = row.get("matched_by") or "related"
        by_match[label] = by_match.get(label, 0) + 1

    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    timed_out = sorted(e["source"] for e in errors if e.get("error") == "timeout")
    payload = {
        "status": "success" if unique else "not_found",
        "success": bool(unique),
        "message": ("Records found successfully" if not timed_out else
                    f"Partial results ({len(timed_out)} source(s) timed out)")
                   if unique else "No records found",
        "mode": "universal",
        "detected_type": kind,
        "count": len(unique), "search_value": target,
        "by_match": by_match,
        "partial": bool(timed_out),
        "timed_out": timed_out,
        "sources": _by_source(unique),
        "errors": errors, "stats": stats_all, "latency_ms": elapsed_ms,
        "data": unique,
    }
    return _respond(request, response, payload)


# ─── ENDPOINT 9: PINCODE ───
@app.get("/db/lookup-pincode")
def db_lookup_pincode(request: Request, response: Response, pincode: str,
                      limit: int | None = None,
                      x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    target = re.sub(r"\s+", "", pincode.strip())
    if not target or not target.isdigit() or len(target) > 9:
        raise HTTPException(status_code=400, detail="Enter a valid pincode (digits, 3-9)")
    row_limit = PINCODE_ROW_LIMIT
    if limit and limit > 0:
        row_limit = min(int(limit), PINCODE_ROW_LIMIT)
    started = time.perf_counter()
    fs = _s3fs_filesystem()
    rows, stats, errors = _search_pincode_dataset(fs, PINCODE_DATASETS, target, row_limit)
    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    payload = {
        "status": "success" if rows else "not_found",
        "success": bool(rows),
        "message": "Records found for this pincode" if rows else "No records found",
        "mode": "pincode",
        "count": len(rows), "search_value": target,
        "partial": bool(stats.get("partial")),
        "sources": _by_source(rows),
        "stats": stats, "errors": errors, "latency_ms": elapsed_ms,
        "data": rows,
    }
    return _respond(request, response, payload)


# ─── ENDPOINT 10: VILLAGE ───
@app.get("/db/lookup-village")
def db_lookup_village(request: Request, response: Response, village: str,
                      pincode: str | None = None,
                      district: str | None = None,
                      state: str | None = None,
                      limit: int | None = None,
                      x_api_key: str | None = Header(default=None)):
    require_api_key(x_api_key)
    target = re.sub(r"\s+", " ", village.strip())
    if not target or len(target) > 120:
        raise HTTPException(status_code=400, detail="Enter a village name")
    row_limit = VILLAGE_ROW_LIMIT
    if limit and limit > 0:
        row_limit = min(int(limit), VILLAGE_ROW_LIMIT)
    started = time.perf_counter()
    fs = _s3fs_filesystem()
    rows, stats, errors = _search_village_dataset(
        fs, VILLAGE_DATASETS, target, row_limit,
        pincode=(pincode or "").strip() or None,
        district=(district or "").strip() or None,
        state=(state or "").strip() or None)
    elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
    payload = {
        "status": "success" if rows else "not_found",
        "success": bool(rows),
        "message": "Records found for this village" if rows else "No records found",
        "mode": "village",
        "count": len(rows), "search_value": target,
        "partial": bool(stats.get("partial")),
        "sources": _by_source(rows),
        "stats": stats, "errors": errors, "latency_ms": elapsed_ms,
        "data": rows,
    }
    return _respond(request, response, payload)


# ─── DASHBOARD ───
@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    sqlite_list = ", ".join(SQLITE_DATABASES.keys())
    parquet_list = ", ".join(f"{k} ({len(v['keys'])} files)" for k, v in PARQUET_DATASETS.items())
    return HTMLResponse(f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AllIndiaDB Monitor</title><style>
*{{box-sizing:border-box}}body{{margin:0;background:#07111f;color:#eaf2ff;font:15px system-ui,sans-serif}}
main{{max-width:1000px;margin:32px auto;padding:18px}}.top{{display:flex;justify-content:space-between;gap:12px;align-items:center;flex-wrap:wrap}}
h1{{margin:0;font-size:25px}}.muted{{color:#9db0c9}}.panel,.card{{background:#101f33;border:1px solid #263b56;border-radius:16px;padding:18px}}
.panel{{margin:20px 0}}.row{{display:flex;gap:10px;flex-wrap:wrap}}input{{flex:1;min-width:220px;background:#07111f;color:white;border:1px solid #36506e;border-radius:10px;padding:14px;font-size:15px}}
button{{background:#2385f5;color:white;border:0;border-radius:10px;padding:14px 20px;font-weight:700;cursor:pointer;font-size:15px}}
button:disabled{{opacity:0.5;cursor:not-allowed}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:12px}}.label{{color:#9db0c9;font-size:13px}}.value{{font-size:22px;font-weight:700;margin-top:8px;overflow-wrap:anywhere}}
#message{{margin-top:12px;color:#9db0c9}}.ok{{color:#54e0a0}}.bad{{color:#ff8585}}
pre{{background:#07111f;border:1px solid #263b56;border-radius:10px;padding:12px;overflow:auto;max-height:600px;font-size:12px;white-space:pre-wrap;word-break:break-word}}
footer{{margin-top:18px;color:#8297b3;font-size:13px}}
.search-big{{font-size:16px;padding:16px}}
</style></head><body><main><div class="top"><div><h1>AllIndiaDB Monitor</h1><div class="muted">SQLite: {sqlite_list}<br>Parquet: {parquet_list}</div></div><button onclick="checkNow()">Refresh status</button></div>
<section class="panel"><div class="row"><input id="key" type="password" placeholder="Enter API key (kept only in this tab)"><button onclick="saveKey()">Connect</button></div><div id="message">Enter your API key to check storage status.</div></section>
<section class="grid">
<div class="card"><div class="label">Connection</div><div class="value" id="connection">—</div></div>
<div class="card"><div class="label">Bucket</div><div class="value" id="object">—</div></div>
<div class="card"><div class="label">File size</div><div class="value" id="size">—</div></div>
<div class="card"><div class="label">Latency</div><div class="value" id="latency">—</div></div>
<div class="card"><div class="label">Last modified</div><div class="value" id="modified">—</div></div>
<div class="card"><div class="label">Last checked</div><div class="value" id="checked">—</div></div>
</section>
<section class="panel">
<div class="label" style="margin-bottom:10px">🔍 Universal Search — phone, alt number, Aadhar, Email, pincode ya village</div>
<div class="row"><input id="anySearch" class="search-big" placeholder="Search anything — number, ID, aadhar, email..."><button onclick="lookupAll()" id="searchBtn">Search Everything</button></div>
<pre id="lookupResult" style="margin-top:14px;display:none"></pre>
</section>
<footer>Read-only. SQLite = batched page range reads. Parquet = footer stats pruning + row-group reads.</footer></main>
<script>
function saveKey(){{const k=document.getElementById('key').value.trim();if(!k){{msg('Please enter the API key.',false);return}}sessionStorage.setItem('allindiadb_api_key',k);checkNow()}}
function msg(t,ok){{const e=document.getElementById('message');e.textContent=t;e.className=ok?'ok':'bad'}}
function pretty(n){{if(n==null)return '—';return (n/1e9).toFixed(3)+' GB / '+(n/1073741824).toFixed(3)+' GiB'}}
async function checkNow(){{const k=document.getElementById('key').value.trim()||sessionStorage.getItem('allindiadb_api_key');if(!k){{msg('Enter API key first.',false);return}}
document.getElementById('key').value=k;msg('Checking…',true);
try{{const r=await fetch('/db/monitor',{{headers:{{'X-API-Key':k}}}});const d=await r.json();if(!r.ok)throw new Error(d.detail||'Request failed');
document.getElementById('connection').textContent=d.object_found?'Connected':'Unavailable';
document.getElementById('connection').className='value '+(d.object_found?'ok':'bad');
document.getElementById('object').textContent=d.bucket||'—';document.getElementById('size').textContent=pretty(d.size_bytes);
document.getElementById('latency').textContent=(d.request_latency_ms==null?'—':d.request_latency_ms+' ms');
document.getElementById('modified').textContent=d.last_modified?new Date(d.last_modified).toLocaleString():'—';
document.getElementById('checked').textContent=d.checked_at?new Date(d.checked_at).toLocaleString():'—';
msg(d.object_found?'Storage healthy.':'Response: '+(d.provider_code||'unknown'),!!d.object_found);
}}catch(e){{msg(e.message,false);document.getElementById('connection').textContent='Check failed';document.getElementById('connection').className='value bad'}}}}
async function lookupAll(){{const v=document.getElementById('anySearch').value.trim();const k=sessionStorage.getItem('allindiadb_api_key');
if(!v){{msg('Enter a value to search.',false);return}}
if(!k){{msg('Enter API key first.',false);return}}
const btn=document.getElementById('searchBtn');btn.disabled=true;btn.textContent='Searching...';
const el=document.getElementById('lookupResult');el.style.display='block';el.textContent='Searching across all sources...';
try{{const r=await fetch('/db/lookup-all?value='+encodeURIComponent(v),{{headers:{{'X-API-Key':k}}}});const d=await r.json();el.textContent=JSON.stringify(d,null,2);
}}catch(e){{el.textContent='Error: '+e.message}}
btn.disabled=false;btn.textContent='Search Everything';
}}
document.getElementById('anySearch').addEventListener('keypress',function(e){{if(e.key==='Enter')lookupAll()}});
document.getElementById('key').value=sessionStorage.getItem('allindiadb_api_key')||'';
</script></body></html>""")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
