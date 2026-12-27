#!/usr/bin/env python3
"""Local-only web interface for creating disposable MongoDB demo clusters."""

from __future__ import annotations

import argparse
import base64
import errno
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import uuid
import webbrowser
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent
DATA_DIR = Path.home() / ".demo-cluster-site" / "data"
VENV_DIR = Path.home() / ".demo-cluster-site" / "venv"
M_DIR = Path.home() / ".local" / "m" / "versions"
DEFAULT_PORT = 27017
WEB_PORT = 8765
NAME_PATTERN = r"[A-Za-z_][A-Za-z0-9_]{0,119}"
MAX_DOCUMENTS = 1_000_000
MAX_DATA_BYTES = 500 * 1024 * 1024
MAX_UPLOAD_CHARACTERS = 1024 * 1024
MAX_BODY_BYTES = 8 * 1024 * 1024
MAX_TEMPLATES = 1000
MAX_INDEXES = 64
MAX_NESTING = 100
RESULT_PREFIX = "DEMO_CLUSTER_RESULT "
ERROR_PREFIX = "DEMO_CLUSTER_ERROR "
LOCK = threading.Lock()
OPERATION_LOCK = threading.Lock()
STATE = {"status": "idle", "message": "Ready to create a cluster.", "logs": [], "connection": "", "topology": "", "ports": []}


INDEXED_FIELDS = {"customer", "_id", "orderid"}

_COMMAND_PATTERNS = [
    "aggregate", "insertMany", "insertOne", "insert",
    "updateMany", "updateOne", "replaceOne", "update",
    "deleteMany", "deleteOne", "remove",
    "createIndex", "dropIndexes", "dropIndex",
    "getIndexes", "listIndexes",
    "countDocuments", "count", "distinct",
    "findOneAndUpdate", "findOneAndDelete", "findOne", "find",
]


def _stage(id_: str, label: str, detail: str, time_: str, status: str = "success") -> dict:
    return {"id": id_, "label": label, "detail": detail, "time": time_, "status": status}


def _stable_seed(query: str) -> int:
    """Deterministic pseudo-random seed so the same query always produces the same trace."""
    return int(hashlib.sha1(query.encode()).hexdigest(), 16)


def _call_args(text: str, name: str) -> str:
    """Return the raw text passed to the first call to `name(`, honoring nested braces/brackets."""
    marker = name + "("
    start = text.find(marker)
    if start == -1:
        return ""
    i = start + len(marker)
    depth = 1
    out: list[str] = []
    while i < len(text) and depth:
        ch = text[i]
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
            if depth == 0:
                break
        out.append(ch)
        i += 1
    return "".join(out)


def _detect_command(query: str) -> str:
    match = re.search(r"\.(" + "|".join(_COMMAND_PATTERNS) + r")\s*\(", query)
    return match.group(1) if match else "find"


def _has_empty_filter(args: str) -> bool:
    return re.sub(r"\s", "", args) in ("", "{}")


def _filter_is_indexed(args: str) -> bool:
    fields = re.findall(r"[\"']?([A-Za-z_][A-Za-z0-9_.]*)[\"']?\s*:", args)
    return any(field.lower() in INDEXED_FIELDS for field in fields)


def _mentions(text: str, *needles: str) -> bool:
    lowered = text.lower()
    return any(needle in lowered for needle in needles)


def _trace_find(query: str, command: str, seed: int, sharded_hint: bool) -> dict:
    args = _call_args(query, command)
    empty_filter = _has_empty_filter(args)
    indexed = (not empty_filter) and _filter_is_indexed(args)
    collection_scan = empty_filter or not indexed
    sorted_query = _mentions(query, ".sort(")
    limited = _mentions(query, ".limit(")
    returned = 20 if limited else (1 if command == "findOne" else 8 + seed % 40)
    docs_examined = returned if indexed else 1200 + seed % 60000
    disk_reads = 2 + seed % 4 if indexed else 9 + seed % 20

    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; read ticket {128 - seed % 15}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Read preference: primary; " + ("scatter-gather across shards" if sharded_hint else "shard key directs request to 1 target"), "24 us", "warning" if sharded_hint else "success"),
        _stage("plan", "Plan evaluation", "Plan cache miss; SBE trials " + ("IXSCAN" if indexed else "COLLSCAN") + " against the alternatives", "178 us", "warning" if collection_scan else "success"),
        _stage("index", "Index navigation", "IXSCAN root -> branch -> leaf -> RecordId" if indexed else "No usable index; COLLSCAN walks every document in table order", "412 us", "warning" if collection_scan else "success"),
        _stage("cache", "Cache vs. disk", f"WT cache miss; {disk_reads} pages satisfied by OS cache and NVMe", "1.8 ms", "warning" if disk_reads > 12 else "success"),
        _stage("pipeline", "Result processing", "FETCH -> PROJECTION" + (" -> SORT in memory" if sorted_query else "") + (" -> LIMIT" if limited else ""), "2.1 ms", "warning" if (sorted_query and collection_scan) else "success"),
        _stage("cursor", "Cursor packaging", f"BSON firstBatch sealed with {returned} document(s) and returned to client", "2.4 ms"),
    ]
    warning = (
        f"Collection scan examines ~{docs_examined:,} documents to return {returned}. Add an index on the filtered field(s)."
        if collection_scan else
        "Index coverage is healthy. The planner selected an IXSCAN and the trial race was short."
    )
    return {
        "query": query, "command": command, "category": "read", "engine": "SBE", "stages": stages,
        "metrics": {"elapsed": "2.4 ms", "keys": docs_examined if indexed else 0, "examined": docs_examined, "returned": returned,
                    "cache": 30 + seed % 40, "disk": disk_reads, "memory": "1.8 MB",
                    "tickets": 128 - seed % 15, "hitRatio": f"{94 - seed % 10}.{seed % 10}%", "faults": disk_reads},
        "metricLabels": {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs returned", "tickets": "Read tickets left"},
        "warning": warning, "collectionScan": collection_scan,
    }


def _trace_aggregate(query: str, seed: int, sharded_hint: bool) -> dict:
    args = _call_args(query, "aggregate")
    ops = re.findall(r"\$([a-zA-Z]+)", args)
    has_match = "match" in ops
    has_group = "group" in ops
    has_sort = "sort" in ops
    has_lookup = "lookup" in ops
    match_args = _call_args(args, "$match") if has_match else ""
    indexed = has_match and _filter_is_indexed(match_args)
    collection_scan = not indexed
    blocking = has_group or has_sort or has_lookup
    docs_examined = (200 + seed % 500) if indexed else (5000 + seed % 80000)
    returned = 5 + seed % 25
    disk_reads = (3 + seed % 6) if indexed else (14 + seed % 25)
    pipeline_text = " -> ".join("$" + op for op in ops) or "$match"

    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; read ticket {128 - seed % 15}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Read preference: primary; " + ("merge required across shards" if sharded_hint else "pipeline runs on 1 target shard"), "26 us", "warning" if sharded_hint else "success"),
        _stage("plan", "Plan evaluation", "Pipeline optimizer reorders stages; " + ("initial $match uses IXSCAN" if indexed else "initial $match falls back to COLLSCAN"), "190 us", "warning" if collection_scan else "success"),
        _stage("index", "Source stage scan", "IXSCAN supplies the $match" if indexed else "COLLSCAN supplies the $match (no usable index)", "430 us", "warning" if collection_scan else "success"),
        _stage("cache", "Cache vs. disk", f"WT cache miss; {disk_reads} pages satisfied by OS cache and NVMe", "1.7 ms", "warning" if disk_reads > 12 else "success"),
        _stage("aggregate", "Aggregation pipeline", f"{pipeline_text} executed stage-by-stage" + (" (a blocking $group/$sort hash table may spill past 100MB)" if blocking and collection_scan else ""), "2.3 ms", "warning" if (blocking and collection_scan) else "success"),
        _stage("cursor", "Cursor packaging", f"BSON firstBatch sealed with {returned} document(s) and returned to client", "2.6 ms"),
    ]
    warning = (
        f"Unindexed $match feeding a blocking stage: ~{docs_examined:,} documents examined before grouping/sorting."
        if (collection_scan and blocking) else
        f"Collection scan examines ~{docs_examined:,} documents before the pipeline can filter them."
        if collection_scan else
        "The pipeline's leading $match is index-covered, keeping downstream stages cheap."
    )
    return {
        "query": query, "command": "aggregate", "category": "aggregate", "engine": "SBE", "stages": stages,
        "metrics": {"elapsed": "2.6 ms", "keys": 0 if collection_scan else docs_examined, "examined": docs_examined, "returned": returned,
                    "cache": 25 + seed % 50, "disk": disk_reads, "memory": "4.2 MB" if blocking else "1.6 MB",
                    "tickets": 128 - seed % 15, "hitRatio": f"{92 - seed % 12}.{seed % 10}%", "faults": disk_reads},
        "metricLabels": {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs returned", "tickets": "Read tickets left"},
        "warning": warning, "collectionScan": collection_scan,
    }


def _trace_insert(query: str, command: str, seed: int, sharded_hint: bool) -> dict:
    args = _call_args(query, command)
    count = 1 if command == "insertOne" else max(1, min(500, args.count("{")))
    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; write ticket {128 - seed % 20}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Write targeted at the shard owning this shard-key range" if sharded_hint else "Write targeted at the primary", "20 us"),
        _stage("validate", "Document validation", f"Schema/BSON validation passes; missing _id fields are generated ({count} document(s))", "55 us"),
        _stage("write", "Storage engine write", f"WiredTiger inserts {count} document(s) into the collection B-tree and updates {1 + seed % 3} index(es)", "310 us"),
        _stage("durability", "Journal & replication", "Write recorded in the journal and appended to the oplog for replica propagation", "1.1 ms"),
        _stage("ack", "Write acknowledgement", "Write concern satisfied (w:1); locks released and client acknowledged", "1.4 ms"),
    ]
    return {
        "query": query, "command": command, "category": "write", "engine": "classic", "stages": stages,
        "metrics": {"elapsed": "1.4 ms", "keys": (1 + seed % 3) * count, "examined": count, "returned": count,
                    "cache": 10 + seed % 20, "disk": 1 + seed % 3, "memory": "0.4 MB",
                    "tickets": 128 - seed % 20, "hitRatio": f"{97 - seed % 5}.{seed % 10}%", "faults": 1 + seed % 3},
        "metricLabels": {"keys": "Index entries updated", "examined": "Documents validated", "returned": "Documents inserted", "tickets": "Write tickets left"},
        "warning": "Insert acknowledged with write concern w:1 — use w:'majority' if durability across replicas matters more than latency.",
        "collectionScan": False,
    }


def _trace_update(query: str, command: str, seed: int, sharded_hint: bool) -> dict:
    args = _call_args(query, command)
    filter_part = args.split("},", 1)[0] if "}," in args else args
    empty_filter = _has_empty_filter(filter_part)
    indexed = (not empty_filter) and _filter_is_indexed(filter_part)
    collection_scan = empty_filter or not indexed
    many = command == "updateMany"
    matched = (40 + seed % 400) if many else 1
    docs_examined = matched if indexed else 2000 + seed % 50000
    moved = seed % 7 == 0

    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; write ticket {128 - seed % 20}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Write targeted at the shard owning this shard-key range" if sharded_hint else "Write targeted at the primary", "22 us"),
        _stage("plan", "Plan evaluation", "Planner picks a path to locate matching documents: " + ("IXSCAN" if indexed else "COLLSCAN"), "160 us", "warning" if collection_scan else "success"),
        _stage("index", "Index navigation", "IXSCAN locates matching RecordIds" if indexed else "COLLSCAN inspects every document to find matches", "400 us", "warning" if collection_scan else "success"),
        _stage("modify", "Apply modification", f"Update operators applied in place to {matched} document(s)" + (" — one grew past its allocation and moved" if moved else ""), "900 us", "warning" if moved else "success"),
        _stage("durability", "Journal & replication", "Write recorded in the journal and appended to the oplog for replica propagation", "1.3 ms"),
        _stage("ack", "Write acknowledgement", "Write concern satisfied; locks released and client acknowledged", "1.6 ms"),
    ]
    warning = (
        f"Unindexed filter: ~{docs_examined:,} documents examined to modify {matched}."
        if collection_scan else
        "Filter is index-covered — only matching documents were touched."
    )
    return {
        "query": query, "command": command, "category": "write", "engine": "classic", "stages": stages,
        "metrics": {"elapsed": "1.6 ms", "keys": 0 if collection_scan else docs_examined, "examined": docs_examined, "returned": matched,
                    "cache": 20 + seed % 30, "disk": (2 + seed % 10) if indexed else (10 + seed % 25), "memory": "0.6 MB",
                    "tickets": 128 - seed % 20, "hitRatio": f"{95 - seed % 8}.{seed % 10}%", "faults": 2 + seed % 10},
        "metricLabels": {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs modified", "tickets": "Write tickets left"},
        "warning": warning, "collectionScan": collection_scan,
    }


def _trace_delete(query: str, command: str, seed: int, sharded_hint: bool) -> dict:
    args = _call_args(query, command)
    empty_filter = _has_empty_filter(args)
    indexed = (not empty_filter) and _filter_is_indexed(args)
    collection_scan = empty_filter or not indexed
    many = command in ("deleteMany", "remove")
    deleted = (30 + seed % 300) if many else 1
    docs_examined = deleted if indexed else 1800 + seed % 45000

    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; write ticket {128 - seed % 20}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Write targeted at the shard owning this shard-key range" if sharded_hint else "Write targeted at the primary", "22 us"),
        _stage("plan", "Plan evaluation", "Planner picks a path to locate matching documents: " + ("IXSCAN" if indexed else "COLLSCAN"), "160 us", "warning" if collection_scan else "success"),
        _stage("index", "Index navigation", "IXSCAN locates matching RecordIds" if indexed else "COLLSCAN inspects every document to find matches", "400 us", "warning" if collection_scan else "success"),
        _stage("remove", "Remove documents", f"WiredTiger removes {deleted} document(s) and frees their pages for reuse", "820 us"),
        _stage("durability", "Journal & replication", "Deletion recorded in the journal and appended to the oplog for replica propagation", "1.2 ms"),
        _stage("ack", "Write acknowledgement", "Write concern satisfied; locks released and client acknowledged", "1.5 ms"),
    ]
    warning = (
        f"Unindexed filter: ~{docs_examined:,} documents examined to delete {deleted}."
        if collection_scan else
        "Filter is index-covered — only matching documents were touched."
    )
    return {
        "query": query, "command": command, "category": "write", "engine": "classic", "stages": stages,
        "metrics": {"elapsed": "1.5 ms", "keys": 0 if collection_scan else docs_examined, "examined": docs_examined, "returned": deleted,
                    "cache": 18 + seed % 30, "disk": (2 + seed % 10) if indexed else (9 + seed % 22), "memory": "0.3 MB",
                    "tickets": 128 - seed % 20, "hitRatio": f"{95 - seed % 8}.{seed % 10}%", "faults": 2 + seed % 10},
        "metricLabels": {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs deleted", "tickets": "Write tickets left"},
        "warning": warning, "collectionScan": collection_scan,
    }


def _trace_create_index(query: str, seed: int, sharded_hint: bool) -> dict:
    spec = _call_args(query, "createIndex")
    fields = re.findall(r"[\"']?([A-Za-z_][A-Za-z0-9_.]*)[\"']?\s*:", spec)
    is_compound = len(fields) > 1
    is_text = "text" in spec
    is_wildcard = "$**" in spec
    docs = 20000 + seed % 400000
    kind = "wildcard" if is_wildcard else "text" if is_text else "compound" if is_compound else "single-field"
    heavy = docs > 150000

    stages = [
        _stage("queue", "Connection & queuing", f"Index build request queued; metadata ticket {128 - seed % 10}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Build scheduled on every shard that owns the collection" if sharded_hint else "Build scheduled on the primary", "30 us"),
        _stage("scan", "Collection scan for keys", f"Background scan reads all {docs:,} existing documents to extract {kind} index keys", "4.1 ms"),
        _stage("buildindex", "External sort & B-tree build", "Keys sorted outside the WiredTiger cache; B-tree built bottom-up from sorted runs" + (" (large collection — sort spills to disk)" if heavy else ""), "9.6 ms", "warning" if heavy else "success"),
        _stage("commit", "Catalog commit", "New index registered in the catalog; cached plans referencing this collection are invalidated", "9.9 ms"),
        _stage("ack", "Build acknowledgement", "createIndex returns once the index is ready for query use", "10 ms"),
    ]
    warning = (
        f"Building on {docs:,} existing documents is a one-time cost — expected, not a bug. Consider building during low-traffic windows."
        if heavy else
        "Collection is small enough that this build completes almost instantly."
    )
    return {
        "query": query, "command": "createIndex", "category": "index-build", "engine": "classic", "stages": stages,
        "metrics": {"elapsed": "10 ms", "keys": docs, "examined": docs, "returned": 1,
                    "cache": 5 + seed % 10, "disk": 8 + seed % 20, "memory": "40 MB" if heavy else "6 MB",
                    "tickets": 128 - seed % 10, "hitRatio": f"{60 - seed % 15}.{seed % 10}%", "faults": 8 + seed % 20},
        "metricLabels": {"keys": "Keys built", "examined": "Docs scanned", "returned": "Indexes created", "tickets": "Metadata tickets left"},
        "warning": warning, "collectionScan": False,
    }


def _trace_list_indexes(query: str, seed: int, sharded_hint: bool) -> dict:
    index_count = 1 + seed % 5
    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; read ticket {128 - seed % 10}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Index metadata merged across shards" if sharded_hint else "Metadata read from the primary", "20 us", "warning" if sharded_hint else "success"),
        _stage("catalog", "Catalog lookup", f"Index definitions read directly from the collection's in-memory catalog entry ({index_count} index(es) found); no documents or B-trees are touched", "60 us"),
        _stage("cursor", "Result return", f"{index_count} index definition(s) returned to client", "90 us"),
    ]
    return {
        "query": query, "command": "getIndexes", "category": "catalog-read", "engine": "classic", "stages": stages,
        "metrics": {"elapsed": "90 us", "keys": 0, "examined": 0, "returned": index_count,
                    "cache": 2, "disk": 0, "memory": "0.1 MB",
                    "tickets": 128 - seed % 10, "hitRatio": "100.0%", "faults": 0},
        "metricLabels": {"keys": "Keys examined", "examined": "Docs examined", "returned": "Indexes listed", "tickets": "Read tickets left"},
        "warning": "Metadata-only read — the catalog entry is always cached in memory, so this never touches collection data.",
        "collectionScan": False,
    }


def _trace_drop_indexes(query: str, seed: int, sharded_hint: bool) -> dict:
    dropped = 1 + seed % 4
    stages = [
        _stage("queue", "Connection & queuing", f"Metadata write ticket {128 - seed % 10}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Drop scheduled on every shard that owns the collection" if sharded_hint else "Drop scheduled on the primary", "20 us"),
        _stage("catalog", "Catalog lookup", f"Collection metadata locked briefly while {dropped} non-_id index definition(s) are located", "95 us"),
        _stage("drop", "Remove B-trees", f"WiredTiger drops {dropped} index B-tree(s) and frees their pages back to the cache/disk (the default _id index is never dropped)", "1.6 ms"),
        _stage("commit", "Catalog commit", "Catalog updated; any cached plans referencing these indexes are invalidated", "1.7 ms"),
        _stage("ack", "Drop acknowledgement", "dropIndexes returns once every targeted index is fully removed", "1.8 ms"),
    ]
    return {
        "query": query, "command": "dropIndexes", "category": "index-drop", "engine": "classic", "stages": stages,
        "metrics": {"elapsed": "1.8 ms", "keys": 0, "examined": 0, "returned": dropped,
                    "cache": 6 + seed % 10, "disk": 3 + seed % 6, "memory": "1 MB",
                    "tickets": 128 - seed % 10, "hitRatio": f"{88 - seed % 10}.{seed % 10}%", "faults": 3 + seed % 6},
        "metricLabels": {"keys": "Pages freed", "examined": "Plans invalidated", "returned": "Indexes dropped", "tickets": "Metadata tickets left"},
        "warning": f"Every query that relied on these {dropped} index(es) will fall back to a collection scan or another index.",
        "collectionScan": False,
    }


def _trace_drop_index(query: str, seed: int, sharded_hint: bool) -> dict:
    stages = [
        _stage("queue", "Connection & queuing", f"Metadata write ticket {128 - seed % 10}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Drop scheduled on every shard that owns the collection" if sharded_hint else "Drop scheduled on the primary", "20 us"),
        _stage("catalog", "Catalog lookup", "Collection metadata locked briefly while the index definition is located", "90 us"),
        _stage("drop", "Remove B-tree", "WiredTiger drops the index's B-tree and frees its pages back to the cache/disk", "1.4 ms"),
        _stage("commit", "Catalog commit", "Catalog updated; any cached plans referencing this index are invalidated", "1.5 ms"),
        _stage("ack", "Drop acknowledgement", "dropIndex returns once the index is fully removed", "1.6 ms"),
    ]
    return {
        "query": query, "command": "dropIndex", "category": "index-drop", "engine": "classic", "stages": stages,
        "metrics": {"elapsed": "1.6 ms", "keys": 0, "examined": 0, "returned": 1,
                    "cache": 5 + seed % 10, "disk": 2 + seed % 5, "memory": "1 MB",
                    "tickets": 128 - seed % 10, "hitRatio": f"{90 - seed % 10}.{seed % 10}%", "faults": 2 + seed % 5},
        "metricLabels": {"keys": "Pages freed", "examined": "Plans invalidated", "returned": "Indexes dropped", "tickets": "Metadata tickets left"},
        "warning": "Queries that relied on this index will fall back to a collection scan or another index — check the plan cache after dropping.",
        "collectionScan": False,
    }


def _trace_count(query: str, seed: int, sharded_hint: bool) -> dict:
    args = _call_args(query, "countDocuments") or _call_args(query, "count")
    empty_filter = _has_empty_filter(args)
    indexed = (not empty_filter) and _filter_is_indexed(args)
    collection_scan = empty_filter or not indexed
    total = 5000 + seed % 90000
    examined = total if collection_scan else (200 + seed % 2000)

    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; read ticket {128 - seed % 15}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Count merged across shards" if sharded_hint else "Count targeted at 1 shard", "20 us", "warning" if sharded_hint else "success"),
        _stage("plan", "Plan evaluation", "Planner checks whether a COUNT_SCAN (index-only) fast path applies", "140 us", "warning" if collection_scan else "success"),
        _stage("index", "Count execution", "COUNT_SCAN tallies matching keys without fetching documents" if not collection_scan else "No covering index; falls back to scanning documents to count them", "380 us", "warning" if collection_scan else "success"),
        _stage("count", "Tally", f"Running total accumulated across {examined:,} examined record(s)", "600 us"),
        _stage("cursor", "Result return", f"Single integer result returned to client", "650 us"),
    ]
    warning = (
        f"No covering index for this filter — counted by examining ~{examined:,} documents instead of index keys alone."
        if collection_scan else
        "COUNT_SCAN used the index to tally matches without touching document bodies."
    )
    return {
        "query": query, "command": "count", "category": "read", "engine": "SBE", "stages": stages,
        "metrics": {"elapsed": "650 us", "keys": 0 if collection_scan else examined, "examined": examined, "returned": 1,
                    "cache": 25 + seed % 30, "disk": (2 + seed % 6) if not collection_scan else (10 + seed % 20), "memory": "0.5 MB",
                    "tickets": 128 - seed % 15, "hitRatio": f"{93 - seed % 10}.{seed % 10}%", "faults": 2 + seed % 10},
        "metricLabels": {"keys": "Keys examined", "examined": "Docs examined", "returned": "Count result", "tickets": "Read tickets left"},
        "warning": warning, "collectionScan": collection_scan,
    }


def _trace_distinct(query: str, seed: int, sharded_hint: bool) -> dict:
    args = _call_args(query, "distinct")
    indexed = _filter_is_indexed(args) or _mentions(args, "customer")
    collection_scan = not indexed
    examined = (300 + seed % 2000) if indexed else (6000 + seed % 70000)
    uniques = 4 + seed % 40

    stages = [
        _stage("queue", "Connection & queuing", f"TCP packet enters globalWorkQueue; read ticket {128 - seed % 15}/128 acquired", "0 us"),
        _stage("routing", "Targeting & routing", "Distinct merged across shards" if sharded_hint else "Distinct targeted at 1 shard", "20 us", "warning" if sharded_hint else "success"),
        _stage("plan", "Plan evaluation", "Planner checks whether the distinct key is covered by an index", "150 us", "warning" if collection_scan else "success"),
        _stage("distinct", "Distinct scan", "Index keys walked directly; duplicates skipped without fetching documents" if indexed else "No covering index; every document is examined to collect unique values", "500 us", "warning" if collection_scan else "success"),
        _stage("cursor", "Result return", f"{uniques} distinct value(s) returned to client", "560 us"),
    ]
    warning = (
        f"Unindexed distinct — ~{examined:,} documents examined to find {uniques} unique values."
        if collection_scan else
        "Distinct key is index-covered, so duplicates are skipped without fetching documents."
    )
    return {
        "query": query, "command": "distinct", "category": "read", "engine": "SBE", "stages": stages,
        "metrics": {"elapsed": "560 us", "keys": 0 if collection_scan else examined, "examined": examined, "returned": uniques,
                    "cache": 25 + seed % 30, "disk": (2 + seed % 6) if indexed else (10 + seed % 20), "memory": "0.6 MB",
                    "tickets": 128 - seed % 15, "hitRatio": f"{93 - seed % 10}.{seed % 10}%", "faults": 2 + seed % 10},
        "metricLabels": {"keys": "Keys examined", "examined": "Docs examined", "returned": "Distinct values", "tickets": "Read tickets left"},
        "warning": warning, "collectionScan": collection_scan,
    }


def query_trace(query: str) -> dict:
    """Translate a MongoDB shell command into an educational, stage-by-stage execution trace.

    The generated pipeline adapts to the detected command: reads walk the planner/index/cache
    path, writes walk validation/storage/durability, index maintenance walks scan/build/commit,
    and so on — rather than forcing every query through the same fixed set of stages.
    """
    seed = _stable_seed(query)
    command = _detect_command(query)
    sharded_hint = _mentions(query, "region", "allshards", "$or")

    if command in ("find", "findOne"):
        return _trace_find(query, command, seed, sharded_hint)
    if command == "aggregate":
        return _trace_aggregate(query, seed, sharded_hint)
    if command in ("insertOne", "insertMany", "insert"):
        return _trace_insert(query, command, seed, sharded_hint)
    if command in ("updateOne", "updateMany", "update", "replaceOne", "findOneAndUpdate"):
        return _trace_update(query, command, seed, sharded_hint)
    if command in ("deleteOne", "deleteMany", "remove", "findOneAndDelete"):
        return _trace_delete(query, command, seed, sharded_hint)
    if command == "createIndex":
        return _trace_create_index(query, seed, sharded_hint)
    if command == "dropIndexes":
        return _trace_drop_indexes(query, seed, sharded_hint)
    if command == "dropIndex":
        return _trace_drop_index(query, seed, sharded_hint)
    if command in ("getIndexes", "listIndexes"):
        return _trace_list_indexes(query, seed, sharded_hint)
    if command in ("countDocuments", "count"):
        return _trace_count(query, seed, sharded_hint)
    if command == "distinct":
        return _trace_distinct(query, seed, sharded_hint)
    return _trace_find(query, "find", seed, sharded_hint)


def add_log(message: str) -> None:
    with LOCK:
        STATE["logs"].append(message)
        STATE["logs"] = STATE["logs"][-250:]


def run(command: list[str], *, check: bool = True, environment: dict[str, str] | None = None) -> None:
    add_log("$ " + " ".join(command))
    process = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=os.environ | environment if environment else None,
    )
    assert process.stdout is not None
    for line in process.stdout:
        add_log(line.rstrip())
    if process.wait() and check:
        raise RuntimeError(f"Command failed: {command[0]}")


def require_macos() -> None:
    if os.uname().sysname != "Darwin":
        raise RuntimeError("This local launcher currently supports macOS only.")


def executable(name: str) -> str | None:
    return shutil.which(name)


def install_dependencies() -> Path:
    require_macos()
    if not executable("brew"):
        raise RuntimeError("Homebrew is required. Install it from https://brew.sh and retry.")

    missing = []
    if not executable("node") or not executable("npm"):
        missing.append("node")
    if not executable("mongosh"):
        missing.append("mongosh")
    if missing:
        add_log("Installing Homebrew dependencies: " + ", ".join(missing))
        run(["brew", "install", *missing])

    if not executable("m"):
        add_log("Installing MongoDB version manager (m)...")
        run(["npm", "install", "--global", "m"])

    python = VENV_DIR / "bin" / "python"
    mlaunch = VENV_DIR / "bin" / "mlaunch"
    pip = VENV_DIR / "bin" / "pip"
    if not mlaunch.exists():
        add_log("Installing mlaunch in an isolated Python environment...")
        run(["python3", "-m", "venv", str(VENV_DIR)])
        run([str(pip), "install", "--upgrade", "pip"])
    dependencies = ["mtools", "psutil", "dateutil", "pymongo", "packaging"]
    check_dependencies = [str(python), "-c", "import " + ", ".join(dependencies)]
    if subprocess.run(check_dependencies, capture_output=True).returncode:
        # mtools 1.7.2 does not declare python-dateutil in all packaging paths.
        # Repair only incomplete environments instead of reinstalling on every create.
        add_log("Installing missing Python dependencies...")
        run([str(pip), "install", "mtools", "psutil", "python-dateutil", "pymongo", "packaging"])
    return mlaunch


def number(payload: dict, key: str, minimum: int, maximum: int, label: str | None = None) -> int:
    label = label or key
    try:
        value = int(payload[key])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"{label} must be a number.") from error
    if not minimum <= value <= maximum:
        raise ValueError(f"{label} must be between {minimum} and {maximum}.")
    return value


def validate(payload: dict) -> dict:
    version = str(payload.get("version", "")).strip()
    if not re.fullmatch(r"\d+\.\d+(?:\.\d+)?", version):
        raise ValueError("Use a MongoDB version such as 7.0 or 8.0.1.")
    topology = payload.get("topology")
    if topology not in {"single", "replica", "sharded"}:
        raise ValueError("Choose a cluster topology.")
    config = {"version": version, "topology": topology, "sample_mb": number(payload, "sample_mb", 0, 500)}
    if topology == "replica":
        config["nodes"] = number(payload, "nodes", 1, 7)
        config["arbiters"] = number(payload, "arbiters", 0, 1)
        if config["arbiters"] >= config["nodes"]:
            raise ValueError("Arbiters must be fewer than replica set nodes.")
    if topology == "sharded":
        config["shards"] = number(payload, "shards", 1, 6)
        config["configs"] = number(payload, "configs", 1, 3)
        config["mongos"] = number(payload, "mongos", 1, 3)
        if config["configs"] not in {1, 3}:
            raise ValueError("Config servers must be 1 or 3.")
    return config


_NUMBER = re.compile(r"[-+]?(?:Infinity|NaN|(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)")
_DATE = re.compile(r"(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:[.,](\d{1,9}))?)?)?\s*(Z|[+-]\d{2}(?::?\d{2})?)?")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _double(value: float) -> dict:
    if value != value:
        return {"$numberDouble": "NaN"}
    if value in (float("inf"), float("-inf")):
        return {"$numberDouble": "Infinity" if value > 0 else "-Infinity"}
    return {"$numberDouble": repr(value)}


def _integer(value: int) -> int | dict:
    """Keep the BSON type MongoDB would pick: int32, then int64, then double."""
    if -(2**31) <= value < 2**31:
        return value
    if -(2**63) <= value < 2**63:
        return {"$numberLong": str(value)}
    return _double(float(str(value)))


def _number_text(value) -> str:
    """Return the digits behind a parsed number, whether it was written bare, quoted or wrapped."""
    if isinstance(value, dict) and len(value) == 1:
        key, value = next(iter(value.items()))
        if key not in {"$numberInt", "$numberLong", "$numberDouble", "$numberDecimal"}:
            raise ValueError("not a number")
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, str) and _NUMBER.fullmatch(value.strip()):
        return value.strip()
    raise ValueError("not a number")


def _whole(value) -> int:
    text = _number_text(value)
    try:
        return int(text)
    except ValueError:
        if float(text) != int(float(text)):
            raise
        return int(float(text))


def _date(value) -> dict:
    if value is None:
        milliseconds = int(time.time() * 1000)
    elif isinstance(value, str):
        match = _DATE.fullmatch(value.strip())
        if not match:
            raise ValueError("not a date")
        year, month, day, hour, minute, second, fraction, zone = match.groups()
        offset = timedelta(0)
        if zone and zone != "Z":
            digits = zone[1:].replace(":", "")
            offset = timedelta(hours=int(digits[:2]), minutes=int(digits[2:] or 0)) * (-1 if zone[0] == "-" else 1)
        moment = datetime(int(year), int(month), int(day), int(hour or 0), int(minute or 0), int(second or 0), tzinfo=timezone.utc) - offset
        elapsed = moment - _EPOCH
        milliseconds = elapsed.days * 86_400_000 + elapsed.seconds * 1000 + int((fraction or "0").ljust(3, "0")[:3])
    else:
        milliseconds = _whole(value)
    return {"$date": {"$numberLong": str(milliseconds)}}


def _base64(value) -> str:
    if not isinstance(value, str):
        raise ValueError("not base64")
    base64.b64decode(value, validate=True)
    return value


def _construct(name: str, arguments: list):
    """Translate a shell constructor such as ObjectId('...') into its Extended JSON form."""
    first = arguments[0] if arguments else None
    if name == "ObjectId":
        value = os.urandom(12).hex() if first is None else first
        if not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{24}", value):
            raise ValueError("not an ObjectId")
        return {"$oid": value}
    if name in {"ISODate", "Date"}:
        return _date(first)
    if name in {"NumberLong", "Long"}:
        return {"$numberLong": str(_whole(first))}
    if name in {"NumberInt", "Int32"}:
        return {"$numberInt": str(_whole(first))}
    if name in {"NumberDecimal", "Decimal128"}:
        return {"$numberDecimal": _number_text(first)}
    if name == "Double":
        return _double(float(_number_text(first)))
    if name == "UUID":
        if first is not None and not isinstance(first, str):
            raise ValueError("not a UUID")
        return {"$uuid": str(uuid.uuid4() if first is None else uuid.UUID(first))}
    if name == "Timestamp":
        fields = first if isinstance(first, dict) else {"t": first, "i": arguments[1]}
        return {"$timestamp": {"t": _whole(fields["t"]), "i": _whole(fields["i"])}}
    if name == "BinData":
        return {"$binary": {"base64": _base64(arguments[1]), "subType": f"{_whole(first):02x}"}}
    if name == "Binary.createFromBase64":
        return {"$binary": {"base64": _base64(first), "subType": f"{_whole(arguments[1]) if len(arguments) > 1 else 0:02x}"}}
    if name == "MinKey":
        return {"$minKey": 1}
    if name == "MaxKey":
        return {"$maxKey": 1}
    raise ValueError("unsupported")


class _DocumentParser:
    """Reads JSON, Extended JSON, or mongosh / legacy shell output as data.

    Uploaded text is parsed here instead of being evaluated by mongosh, so a file a customer
    supplies cannot run code. Values come back in Extended JSON form, for example
    ObjectId('...') becomes {"$oid": "..."}, ready for EJSON.parse inside mongosh.
    """

    _KEY = re.compile(r"[A-Za-z_$][\w$]*|\d+")
    _WORD = re.compile(r"[A-Za-z_$][\w$.]*")
    _LITERALS = {"true": True, "false": False, "null": None, "undefined": None}
    _ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f", "v": "\v", "0": "\0"}

    def __init__(self, text: str):
        self.text = text
        self.pos = 0
        self.depth = 0

    def error(self, message: str) -> ValueError:
        return ValueError(f"{message} (line {self.text.count(chr(10), 0, self.pos) + 1}).")

    def peek(self) -> str:
        while self.pos < len(self.text) and self.text[self.pos].isspace():
            self.pos += 1
        return self.text[self.pos] if self.pos < len(self.text) else ""

    def take(self, pattern: re.Pattern) -> str:
        match = pattern.match(self.text, self.pos)
        if not match:
            if self.pos >= len(self.text):
                raise self.error("Unexpected end of input")
            raise self.error(f"Unexpected character {self.text[self.pos]!r}")
        self.pos = match.end()
        return match.group()

    def value(self):
        char = self.peek()
        if not char:
            raise self.error("Unexpected end of input")
        if self.text.startswith("...", self.pos):
            raise self.error("mongosh shortened this output with '...'; print the full value with EJSON.stringify(...) and try again")
        if char in "{[":
            self.depth += 1
            if self.depth > MAX_NESTING:
                raise self.error(f"Nesting deeper than {MAX_NESTING} levels is not supported")
            result = self.document() if char == "{" else self.sequence("]")
            self.depth -= 1
            return result
        if char in "\"'":
            return self.string()
        if char in "-+." or char.isdigit():
            token = self.take(_NUMBER)
            return _integer(int(token)) if re.fullmatch(r"[-+]?\d+", token) else _double(float(token))
        return self.word()

    def document(self) -> dict:
        self.pos += 1
        result = {}
        while True:
            char = self.peek()
            if char == "}":
                self.pos += 1
                return result
            key = self.string() if char and char in "\"'" else self.take(self._KEY)
            if self.peek() != ":":
                raise self.error(f"Expected ':' after the key {key!r}")
            self.pos += 1
            result[key] = self.value()
            char = self.peek()
            if char == ",":
                self.pos += 1
            elif char != "}":
                raise self.error("Expected ',' or '}'")

    def sequence(self, closing: str) -> list:
        self.pos += 1
        items = []
        while True:
            if self.peek() == closing:
                self.pos += 1
                return items
            items.append(self.value())
            char = self.peek()
            if char == ",":
                self.pos += 1
            elif char != closing:
                raise self.error(f"Expected ',' or '{closing}'")

    def string(self) -> str:
        quote = self.text[self.pos]
        self.pos += 1
        parts = []
        while True:
            if self.pos >= len(self.text):
                raise self.error("Unterminated string")
            char = self.text[self.pos]
            self.pos += 1
            if char == quote:
                return "".join(parts)
            if char != "\\":
                parts.append(char)
                continue
            escape = self.text[self.pos:self.pos + 1]
            self.pos += 1
            if escape in ("u", "x"):
                length = 4 if escape == "u" else 2
                digits = self.text[self.pos:self.pos + length]
                if not re.fullmatch(rf"[0-9a-fA-F]{{{length}}}", digits):
                    raise self.error("Invalid escape sequence in a string")
                parts.append(chr(int(digits, 16)))
                self.pos += length
            else:
                parts.append(self._ESCAPES.get(escape, escape))

    def word(self):
        name = self.take(self._WORD)
        if name == "new":
            self.peek()
            name = self.take(self._WORD)
        if self.peek() != "(":
            if name in self._LITERALS:
                return self._LITERALS[name]
            if name in {"Infinity", "NaN"}:
                return _double(float(name))
            if name in {"Object", "Array"}:
                raise self.error(f"mongosh shortened this output to [{name}]; print the full value with EJSON.stringify(...) and try again")
            raise self.error(f"Unexpected word {name!r}")
        arguments = self.sequence(")")
        try:
            return _construct(name, arguments)
        except (ArithmeticError, LookupError, TypeError, ValueError):
            raise self.error(f"Unsupported or invalid value {name}(...)") from None


def parse_values(text: str) -> list:
    """Parse every top-level value in the text; several values cover newline-delimited JSON."""
    parser = _DocumentParser(text.lstrip("\ufeff"))
    values = []
    while parser.peek():
        values.append(parser.value())
        if parser.peek() in (",", ";"):
            parser.pos += 1
    return values


def uploaded_values(payload: dict, key: str, label: str) -> list:
    """Return the values in an uploaded or pasted text field, unwrapping a single top-level array."""
    text = payload.get(key)
    if not isinstance(text, str) or not text.strip():
        raise ValueError(f"Upload or paste the {label}.")
    if len(text) > MAX_UPLOAD_CHARACTERS:
        raise ValueError(f"The {label} must be 1 MB or smaller.")
    try:
        values = parse_values(text)
    except ValueError as error:
        raise ValueError(f"Could not read the {label}: {error}") from error
    return values[0] if len(values) == 1 and isinstance(values[0], list) else values


def collection_name(payload: dict) -> str:
    collection = str(payload.get("collection", "")).strip()
    if not re.fullmatch(NAME_PATTERN, collection):
        raise ValueError("Collection names must start with a letter or underscore and use only letters, numbers, or underscores.")
    return collection


def additional_data_config(payload: dict) -> dict:
    mode = payload.get("mode", "fields")
    if mode not in {"fields", "example"}:
        raise ValueError("Choose how the documents are generated.")
    config = {
        "collection": collection_name(payload),
        "mode": mode,
        "documents": number(payload, "documents", 1, MAX_DOCUMENTS, "Number of documents"),
        "max_bytes": MAX_DATA_BYTES,
    }
    if mode == "example":
        templates = uploaded_values(payload, "example", "example document")
        if not templates or any(not isinstance(template, dict) or not template for template in templates):
            raise ValueError('The example must be a document with at least one field, such as {"name": "Ada", "age": 36}, or an array of such documents.')
        if len(templates) > MAX_TEMPLATES:
            raise ValueError(f"Upload at most {MAX_TEMPLATES} example documents.")
        # Kept as text so the script can restore exact BSON types with EJSON.parse.
        config["templates"] = json.dumps(templates)
        return config
    fields = [field.strip() for field in str(payload.get("fields", "")).split(",") if field.strip()]
    if not fields:
        raise ValueError("Enter at least one field name.")
    if len(fields) != len(set(fields)) or any(not re.fullmatch(NAME_PATTERN, field) for field in fields):
        raise ValueError("Field names must be unique and use only letters, numbers, or underscores.")
    config["fields"] = fields
    config["document_bytes"] = number(payload, "document_bytes", 128, 1024 * 1024, "Document size")
    megabytes = config["documents"] * config["document_bytes"] / (1024 * 1024)
    if megabytes > MAX_DATA_BYTES / (1024 * 1024):
        raise ValueError(f"That is about {megabytes:,.0f} MB of data; the limit is {MAX_DATA_BYTES // (1024 * 1024)} MB. Lower the number of documents or the document size.")
    return config


def index_config(payload: dict) -> dict:
    collection = collection_name(payload)
    indexes = []
    for entry in uploaded_values(payload, "indexes", "getIndexes() output"):
        if not isinstance(entry, dict) or not isinstance(entry.get("key"), dict) or not entry["key"]:
            raise ValueError("Each index needs a key, as printed by getIndexes(), such as { v: 2, key: { email: 1 }, name: 'email_1' }.")
        # v and ns describe the source collection and background is obsolete; the target server sets its own.
        indexes.append({name: value for name, value in entry.items() if name not in {"v", "ns", "background"}})
    if not indexes:
        raise ValueError("No index definitions were found in the getIndexes() output.")
    if len(indexes) > MAX_INDEXES:
        raise ValueError(f"MongoDB allows {MAX_INDEXES} indexes per collection; the upload has {len(indexes)}.")
    return {"collection": collection, "indexes": json.dumps(indexes), "count": len(indexes)}


def stop_cluster(mlaunch: Path | None = None) -> None:
    if mlaunch and DATA_DIR.exists():
        run([str(mlaunch), "stop", "--dir", str(DATA_DIR)], check=False)
    processes = demo_processes()
    if not processes:
        return
    add_log(f"Stopping {len(processes)} remaining demo MongoDB process(es)...")
    for process_id in processes:
        try:
            os.kill(process_id, signal.SIGTERM)
        except ProcessLookupError:
            pass
    alive = wait_for_processes(processes, timeout=10)
    for process_id in alive:
        try:
            os.kill(process_id, signal.SIGKILL)
        except ProcessLookupError:
            pass
    wait_for_processes(alive, timeout=5)


def demo_processes() -> list[int]:
    data_path = str(DATA_DIR)
    processes = []
    result = subprocess.run(["ps", "-axo", "pid=,command="], capture_output=True, text=True, check=True)
    for line in result.stdout.splitlines():
        process_id, _, command = line.strip().partition(" ")
        if data_path in command:
            processes.append(int(process_id))
    return processes


def wait_for_processes(processes: list[int], timeout: float) -> list[int]:
    deadline = time.monotonic() + timeout
    while True:
        alive = []
        for process_id in processes:
            try:
                os.kill(process_id, 0)
                alive.append(process_id)
            except ProcessLookupError:
                pass
        if not alive or time.monotonic() >= deadline:
            return alive
        time.sleep(0.1)


def ports_available(start_port: int, process_count: int) -> bool:
    for port in range(start_port, start_port + process_count):
        with socket.socket() as connection:
            if connection.connect_ex(("127.0.0.1", port)) == 0:
                return False
    return True


def available_port_range(process_count: int) -> range:
    for start_port in range(DEFAULT_PORT, 65536 - process_count):
        if ports_available(start_port, process_count):
            return range(start_port, start_port + process_count)
    raise RuntimeError("No contiguous local port range is available for the requested cluster.")


def wait_for_primary(port: int) -> None:
    deadline = time.monotonic() + 30
    command = [
        "mongosh",
        f"mongodb://127.0.0.1:{port}/?replicaSet=replset",
        "--quiet",
        "--eval",
        "db.hello().isWritablePrimary ? 'ready' : ''",
    ]
    while time.monotonic() < deadline:
        result = subprocess.run(command, capture_output=True, text=True)
        if result.returncode == 0 and result.stdout.strip() == "ready":
            return
        time.sleep(0.1)
    raise RuntimeError("Replica set did not elect a writable primary within 30 seconds.")


def cluster_nodes(topology: str, ports: list[int]) -> list[dict]:
    nodes = [{"port": port, "role": "node", "running": False} for port in ports]
    for node in nodes:
        with socket.socket() as connection:
            node["running"] = connection.connect_ex(("127.0.0.1", node["port"])) == 0
    if topology != "replica" or not any(node["running"] for node in nodes):
        return nodes
    command = ["mongosh", f"mongodb://127.0.0.1:{ports[0]}/?replicaSet=replset", "--quiet", "--eval", "print(JSON.stringify(db.hello()))"]
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=2)
        hello = json.loads(result.stdout) if result.returncode == 0 else {}
        primary_port = int(hello.get("primary", "localhost:0").rsplit(":", 1)[-1])
        for node in nodes:
            node["role"] = "primary" if node["port"] == primary_port else "secondary"
    except (ValueError, subprocess.TimeoutExpired):
        pass
    return nodes


def execute_shell(command: str) -> str:
    if not command.strip():
        raise ValueError("Enter a MongoDB shell command.")
    with LOCK:
        connection = STATE["connection"]
    if not connection:
        raise RuntimeError("Create a cluster before using the shell.")
    add_log(f"> {command}")
    try:
        result = subprocess.run(["mongosh", connection, "--quiet", "--eval", command], capture_output=True, text=True, timeout=15)
    except subprocess.TimeoutExpired as error:
        raise RuntimeError("MongoDB shell command timed out after 15 seconds.") from error
    output = (result.stdout + result.stderr).strip() or "(no output)"
    for line in output.splitlines():
        add_log(line)
    return output


def load_sample_data(sample_mb: int, connection: str) -> None:
    if not sample_mb:
        return
    documents = sample_mb * 500
    add_log(f"Loading approximately {sample_mb} MB of sample data ({documents:,} documents)...")
    script = f"""
const collection = db.getSiblingDB('demo').getCollection('orders');
collection.drop();
const total = {documents};
for (let start = 0; start < total; start += 1000) {{
  const batch = [];
  for (let i = start; i < Math.min(start + 1000, total); i++) {{
    batch.push({{orderId: i, customer: `customer-${{i % 1000}}`, amount: (i % 500) + 0.99,
      createdAt: new Date(), tags: ['demo', `tier-${{i % 4}}`], details: {{sequence: i, source: 'demo-cluster-site'}}}});
  }}
  collection.insertMany(batch);
}}
collection.createIndex({{customer: 1, createdAt: -1}});
print(`Inserted ${{total}} documents into demo.orders.`);
"""
    run(["mongosh", connection, "--quiet", "--eval", script])


def run_mongosh_script(connection: str, body: str, data: dict, *, announce: bool = True, timeout: float | None = None) -> dict:
    """Run a generated mongosh script and return the JSON object it reports.

    `data` reaches the script as the constant `input` through a temporary file, because an
    upload can be larger than a command line allows. The script reports its outcome on a
    RESULT_PREFIX line and a failure on an ERROR_PREFIX line; every other line goes to the log.
    With `timeout`, a script still running after that many seconds is stopped and reported.
    """
    handle = tempfile.NamedTemporaryFile("w", encoding="utf-8", prefix="demo-cluster-site-", suffix=".json", delete=False)
    try:
        with handle:
            json.dump(data, handle)
        script = (
            "try {\n"
            f"const RESULT_PREFIX = {json.dumps(RESULT_PREFIX)};\n"
            f"const input = JSON.parse(require('fs').readFileSync({json.dumps(handle.name)}, 'utf8'));\n"
            f"{body}\n"
            "} catch (error) {\n"
            f"  print({json.dumps(ERROR_PREFIX)} + String(error.message || error).split('\\n')[0]);\n"
            "  quit(1);\n"
            "}"
        )
        if announce:
            add_log(f"$ mongosh {connection} --quiet --eval <generated script>")
        process = subprocess.Popen(["mongosh", connection, "--quiet", "--eval", script], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        assert process.stdout is not None
        expired = threading.Event()
        watchdog = threading.Timer(timeout, lambda: (expired.set(), process.kill())) if timeout else None
        if watchdog:
            watchdog.start()
        try:
            result, failure = {}, ""
            for line in process.stdout:
                line = line.rstrip()
                if line.startswith(RESULT_PREFIX):
                    result = json.loads(line[len(RESULT_PREFIX):])
                elif line.startswith(ERROR_PREFIX):
                    failure = line[len(ERROR_PREFIX):]
                elif line:
                    add_log(line)
            status = process.wait()
        finally:
            if watchdog:
                watchdog.cancel()
        if expired.is_set():
            raise RuntimeError(f"The command was stopped after {timeout:.0f} seconds without finishing.")
        if status or failure:
            raise RuntimeError(failure or "Command failed: mongosh")
        return result
    finally:
        os.unlink(handle.name)


# Shared tail of both data scripts. Expects collection, makeDocument(index) and batchSize.
INSERT_SCRIPT = """
let inserted = 0;
while (inserted < input.documents) {
  const batch = [];
  for (let index = inserted; index < Math.min(inserted + batchSize, input.documents); index++) batch.push(makeDocument(index));
  collection.insertMany(batch);
  const before = inserted;
  inserted += batch.length;
  if (Math.floor(inserted / 100000) > Math.floor(before / 100000) && inserted < input.documents) print(`Inserted ${inserted} of ${input.documents} documents...`);
}
print(`Inserted ${inserted} documents into demo.${input.collection}.`);
print(RESULT_PREFIX + JSON.stringify({inserted}));
"""

FIELD_DATA_SCRIPT = """
const collection = db.getSiblingDB('demo').getCollection(input.collection);
const build = (index, padding) => {
  const document = {sequence: index, createdAt: new Date()};
  for (let fieldIndex = 0; fieldIndex < input.fields.length; fieldIndex++) {
    const field = input.fields[fieldIndex];
    document[field] = fieldIndex % 3 === 0 ? `${field}-${index}` : fieldIndex % 3 === 1 ? index : {value: index, label: `${field}-${index}`};
  }
  if (padding) document._padding = padding;
  return document;
};
// Pad up to the requested size: 17 bytes go to the _id MongoDB adds and 15 to the _padding field itself.
const padding = 'x'.repeat(Math.max(0, input.document_bytes - bsonsize(build(input.documents - 1, '')) - 32));
const makeDocument = index => build(index, padding);
const batchSize = Math.max(1, Math.min(1000, Math.floor(8 * 1048576 / input.document_bytes)));
print(`Each document is about ${bsonsize(build(input.documents - 1, padding)) + 17} bytes.`);
""" + INSERT_SCRIPT

EXAMPLE_DATA_SCRIPT = """
const collection = db.getSiblingDB('demo').getCollection(input.collection);
let templates;
try {
  // Strict parsing keeps the exact BSON type of every number (Int32, Long, Double, Decimal128).
  templates = EJSON.parse(input.templates, {relaxed: false});
} catch (error) {
  throw new Error(`The example document has an invalid Extended JSON value: ${error.message}`);
}
const isDocument = value => value !== null && typeof value === 'object' && !Array.isArray(value) && !(value instanceof Date) && !value._bsontype;
if (!templates.every(isDocument)) throw new Error('The example must be a document, or an array of documents.');
const averageBytes = templates.reduce((total, template) => total + bsonsize(template), 0) / templates.length;
if (averageBytes * input.documents > input.max_bytes) {
  throw new Error(`${input.documents} documents like this example need about ${Math.ceil(averageBytes * input.documents / 1048576)} MB; the limit is ${input.max_bytes / 1048576} MB. Lower the number of documents.`);
}

const randomInt = (minimum, maximum) => Math.floor(minimum + Math.random() * (maximum - minimum + 1));
const randomDigits = text => text.replace(/\\d/g, () => randomInt(0, 9));
const randomHex = text => text.replace(/[0-9a-f]/gi, () => randomInt(0, 15).toString(16));
const decimalPlaces = text => (text.split('.')[1] || '').length;
// Stay within half the example's magnitude, keep its sign when it is not negative, and keep its precision.
const similarNumber = (value, decimals) => {
  if (!Number.isFinite(value)) return value;
  const next = value + (Math.random() * 2 - 1) * Math.max(Math.abs(value) / 2, decimals ? 1 : 10);
  return Number((value >= 0 ? Math.abs(next) : next).toFixed(decimals));
};
const similarDate = value => new Date(value.getTime() - randomInt(0, 365 * 86400000));
const DATE_TEXT = /^\\d{4}-\\d{2}-\\d{2}(T\\d{2}:\\d{2}(:\\d{2}(\\.\\d+)?)?Z?)?$/;
const similarString = (value, key, index) => {
  if (!value) return value;
  const email = value.match(/^([^@\\s]+)@([^@\\s]+\\.[^@\\s]+)$/);
  if (email) return `${email[1].replace(/\\d+$/, '')}${index + 1}@${email[2]}`;
  if (/^[0-9a-f]{24}$/i.test(value) || /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(value)) return randomHex(value);
  if (DATE_TEXT.test(value)) {
    // A time without a zone is read as UTC so the output keeps the same clock format.
    const moment = new Date(value.length > 10 && !value.endsWith('Z') ? value + 'Z' : value);
    if (Number.isNaN(moment.getTime())) return value;
    const text = similarDate(moment).toISOString();
    if (!value.endsWith('Z')) return text.slice(0, value.length);
    return value.includes('.') ? text : text.replace(/\\.\\d+Z$/, 'Z');
  }
  if (/\\d/.test(value)) return randomDigits(value);
  // A short single word is treated as a category (status: 'active') and kept; other text gets a counter.
  if (/\\s/.test(value) || value.length > 20 || /name|title|label/i.test(key)) return `${value} ${index + 1}`;
  return value;
};
const similar = (value, key, index) => {
  if (value === null || value === undefined) return value;
  if (typeof value === 'string') return similarString(value, key, index);
  if (typeof value === 'boolean') return Math.random() < 0.5;
  if (typeof value === 'number') return similarNumber(value, Number.isInteger(value) ? 0 : decimalPlaces(String(value)));
  if (value instanceof Date) return similarDate(value);
  if (Array.isArray(value)) return value.map(item => similar(item, key, index));
  switch (value._bsontype) {
    case undefined: return Object.fromEntries(Object.entries(value).map(([name, item]) => [name, similar(item, name, index)]));
    case 'ObjectId': return new ObjectId();
    case 'Int32': return new Int32(Math.max(-2147483648, Math.min(2147483647, similarNumber(value.valueOf(), 0))));
    case 'Long': return Long.fromNumber(similarNumber(value.toNumber(), 0));
    case 'Double': return new Double(similarNumber(value.valueOf(), decimalPlaces(String(value.valueOf()))));
    case 'Decimal128': {
      const text = value.toString();
      return /^-?\\d+(\\.\\d+)?$/.test(text) ? Decimal128.fromString(similarNumber(Number(text), decimalPlaces(text)).toFixed(decimalPlaces(text))) : value;
    }
    case 'Binary': return value.sub_type === 4 ? new UUID() : value;
    default: return value;
  }
};
// Generated _id values must be unique, which only fresh ObjectIds and UUIDs guarantee.
const regenerable = value => Boolean(value) && (value._bsontype === 'ObjectId' || (value._bsontype === 'Binary' && value.sub_type === 4));
if (templates.some(template => '_id' in template && !regenerable(template._id))) {
  print('The example _id is not an ObjectId or UUID, so MongoDB assigns a new ObjectId to each generated document.');
}
const makeDocument = index => {
  const template = templates[index % templates.length];
  const document = similar(template, '', index);
  if ('_id' in template && !regenerable(template._id)) delete document._id;
  return document;
};
const batchSize = Math.max(1, Math.min(1000, Math.floor(8 * 1048576 / averageBytes)));
print(`Generating ${input.documents} documents from ${templates.length} example document(s) of about ${Math.round(averageBytes)} bytes.`);
""" + INSERT_SCRIPT

INDEX_SCRIPT = """
const database = db.getSiblingDB('demo');
const collection = database.getCollection(input.collection);
let specs;
try {
  specs = EJSON.parse(input.indexes, {relaxed: true});
} catch (error) {
  throw new Error(`The getIndexes() output has an invalid Extended JSON value: ${error.message}`);
}
const result = {created: [], existing: [], skipped: [], failed: []};
for (const spec of specs) {
  const name = typeof spec.name === 'string' && spec.name ? spec.name : Object.entries(spec.key).map(([field, direction]) => `${field}_${direction}`).join('_');
  if (name === '_id_' || (Object.keys(spec.key).length === 1 && spec.key._id === 1)) {
    result.skipped.push(name);
    print(`Skipped ${name}: every collection already has the _id index.`);
    continue;
  }
  let names = [];
  try {
    names = collection.getIndexes().map(index => index.name);
  } catch (error) {
    // The collection does not exist yet; creating the first index creates it.
  }
  try {
    const reply = database.runCommand({createIndexes: input.collection, indexes: [{...spec, name}]});
    if (!reply.ok) throw new Error(reply.errmsg || 'createIndexes failed');
    if (names.includes(name)) {
      result.existing.push(name);
      print(`Already exists: ${name}`);
    } else {
      result.created.push(name);
      print(`Created ${name} on ${EJSON.stringify(spec.key)}`);
    }
  } catch (error) {
    const reason = String(error.message || error).split('\\n')[0];
    result.failed.push({name, error: reason});
    print(`Failed ${name}: ${reason}`);
  }
}
print(RESULT_PREFIX + JSON.stringify(result));
"""


def live_connection(action: str) -> str:
    with LOCK:
        connection = STATE["connection"]
    if not connection:
        raise RuntimeError(f"Create a cluster before {action}.")
    return connection


def add_collection_data(config: dict) -> None:
    namespace = f"demo.{config['collection']}"
    try:
        connection = live_connection("adding data")
        started = f"Adding {config['documents']:,} documents to {namespace}..."
        with LOCK:
            STATE.update(status="working", message=started)
        add_log(started)
        script = EXAMPLE_DATA_SCRIPT if config["mode"] == "example" else FIELD_DATA_SCRIPT
        result = run_mongosh_script(connection, script, config)
        finished = f"Added {result.get('inserted', 0):,} documents to {namespace}."
        with LOCK:
            STATE.update(status="ready", message=finished)
        add_log(finished)
    except Exception as error:
        add_log(f"ERROR: {error}")
        with LOCK:
            STATE.update(status="error", message=str(error))


def create_indexes(config: dict) -> None:
    namespace = f"demo.{config['collection']}"
    try:
        connection = live_connection("creating indexes")
        started = f"Creating {config['count']} index(es) on {namespace}..."
        with LOCK:
            STATE.update(status="working", message=started)
        add_log(started)
        result = run_mongosh_script(connection, INDEX_SCRIPT, config)
        counts = [(len(result.get(key, [])), label) for key, label in (("created", "created"), ("existing", "already existed"), ("skipped", "skipped"), ("failed", "failed"))]
        summary = f"Indexes on {namespace}: " + ", ".join(f"{count} {label}" for count, label in counts if count or label == "created") + "."
        if result.get("failed"):
            raise RuntimeError(summary + " The activity log has the reason for each failure.")
        with LOCK:
            STATE.update(status="ready", message=summary)
        add_log(summary)
    except Exception as error:
        add_log(f"ERROR: {error}")
        with LOCK:
            STATE.update(status="error", message=str(error))


# Runs one shell command typed into the visualizer and reports what really happened.
# The command is first recorded (db is replaced by a recorder, so nothing runs), then turned
# into the equivalent database command so it can be explained and, where needed, executed.
VISUALIZE_SCRIPT = r"""
const USAGE = 'Enter one collection command that starts with db., such as db.orders.find({ status: "active" }). Use the shell in Cluster lab for anything else.';
const SUPPORTED = 'find, findOne, aggregate, countDocuments, distinct, insertOne, insertMany, updateOne, updateMany, replaceOne, deleteOne, deleteMany, findOneAndUpdate, findOneAndReplace, findOneAndDelete, createIndex, dropIndex, dropIndexes and getIndexes';
const STEPS = Symbol('steps');
const recorder = steps => new Proxy(function () {}, {
  get: (target, property) => property === STEPS ? steps : (typeof property === 'symbol' || property === 'then') ? undefined : recorder([...steps, {get: property}]),
  apply: (target, self, args) => recorder([...steps, {call: args}]),
});
let recorded;
try {
  recorded = new Function('db', `return (${input.query.replace(/[;\s]+$/, '')}\n);`)(recorder([]));
} catch (error) {
  throw new Error(`The shell could not read this command: ${error.message}`);
}
const steps = recorded === null || recorded === undefined ? undefined : recorded[STEPS];
if (!Array.isArray(steps) || !steps.length) throw new Error(USAGE);

const isCall = position => Boolean(steps[position]) && 'call' in steps[position];
let databaseName = input.database, position = 0;
if (steps[0].get === 'getSiblingDB' && isCall(1)) { databaseName = String(steps[1].call[0]); position = 2; }
const names = [];
let method = null, args = [];
while (position < steps.length) {
  const step = steps[position];
  if (!('get' in step)) throw new Error(USAGE);
  if (!isCall(position + 1)) { names.push(step.get); position += 1; continue; }
  if (!names.length && step.get === 'getCollection') { names.push(String(steps[position + 1].call[0])); position += 2; continue; }
  method = step.get;
  args = steps[position + 1].call;
  position += 2;
  // db.orders.explain().find(...) is traced as the find it wraps.
  if (method !== 'explain' || !steps[position] || !isCall(position + 1)) break;
}
if (!method || !names.length) throw new Error(USAGE);
const modifiers = [];
for (; position < steps.length; position += 2) {
  if (!('get' in steps[position]) || !isCall(position + 1)) throw new Error(USAGE);
  modifiers.push({name: steps[position].get, args: steps[position + 1].call});
}

const collectionName = names.join('.');
const [first, second, third] = args;
const plain = value => value !== null && typeof value === 'object' && !Array.isArray(value);
// A db call inside the arguments was only recorded, never run, so its value does not exist.
const nested = value => typeof value === 'function' ? Boolean(value[STEPS])
  : Array.isArray(value) ? value.some(nested)
  : plain(value) && Object.getPrototypeOf(value) === Object.prototype && Object.values(value).some(nested);
if ([args, ...modifiers.map(modifier => modifier.args)].some(nested)) {
  throw new Error('A command inside another command is not supported by the visualizer. Run the inner command first and paste its value.');
}
const object = value => plain(value) ? value : {};
const pick = (source, keys) => Object.fromEntries(keys.filter(key => key in source).map(key => [key, source[key]]));
const IGNORED = new Set(['toArray', 'pretty', 'forEach', 'map', 'next', 'hasNext', 'tryNext', 'itcount', 'explain', 'batchSize', 'comment', 'readPref', 'readConcern', 'noCursorTimeout', 'close']);
const applyModifiers = (target, allowed) => {
  for (const modifier of modifiers) {
    if (modifier.name in allowed) target[allowed[modifier.name]] = modifier.args.length ? modifier.args[0] : true;
    else if (!IGNORED.has(modifier.name)) throw new Error(`.${modifier.name}() after ${method}() is not supported by the visualizer.`);
  }
};
const needs = (condition, message) => { if (!condition) throw new Error(message); };

let kind, command, explainable = true, writes = false;
switch (method) {
  case 'find': case 'findOne':
    kind = 'find';
    command = {find: collectionName, filter: object(first), ...pick(object(third), ['sort', 'limit', 'skip', 'hint', 'collation', 'allowDiskUse', 'min', 'max'])};
    if (plain(second)) command.projection = second;
    applyModifiers(command, {sort: 'sort', limit: 'limit', skip: 'skip', project: 'projection', projection: 'projection', hint: 'hint', collation: 'collation', allowDiskUse: 'allowDiskUse', min: 'min', max: 'max', returnKey: 'returnKey', showRecordId: 'showRecordId'});
    if (method === 'findOne') { command.limit = 1; command.singleBatch = true; }
    break;
  case 'aggregate': {
    kind = 'aggregate';
    const pipeline = Array.isArray(first) ? first : args.filter(plain);
    needs(pipeline.every(plain), 'aggregate() needs an array of stages, such as [{ $match: { status: "active" } }].');
    needs(!pipeline.some(stage => '$out' in stage || '$merge' in stage), 'Pipelines that end in $out or $merge are not supported by the visualizer. Run them from the shell in Cluster lab.');
    command = {aggregate: collectionName, pipeline, cursor: {}, ...pick(Array.isArray(first) ? object(second) : {}, ['allowDiskUse', 'collation', 'hint', 'let'])};
    applyModifiers(command, {});
    break;
  }
  case 'countDocuments': {
    kind = 'count';
    const options = object(second);
    const pipeline = [{$match: object(first)}];
    if (options.skip) pipeline.push({$skip: options.skip});
    if (options.limit) pipeline.push({$limit: options.limit});
    command = {aggregate: collectionName, pipeline: [...pipeline, {$group: {_id: 1, n: {$sum: 1}}}], cursor: {}, ...pick(options, ['hint', 'collation'])};
    applyModifiers(command, {});
    break;
  }
  case 'count':
    kind = 'count';
    command = {count: collectionName, query: object(first)};
    applyModifiers(command, {});
    break;
  case 'distinct':
    kind = 'distinct';
    needs(typeof first === 'string' && first, 'distinct() needs a field name, such as db.orders.distinct("status").');
    command = {distinct: collectionName, key: first, query: object(second)};
    applyModifiers(command, {});
    break;
  case 'updateOne': case 'updateMany': case 'update': case 'replaceOne': {
    kind = 'update'; writes = true;
    needs(plain(first) && (plain(second) || Array.isArray(second)), `${method}() needs a filter and an update, such as db.orders.${method}({ status: "new" }, { $set: { status: "paid" } }).`);
    const options = object(third);
    const statement = {q: first, u: second, multi: method === 'updateMany' || (method === 'update' && options.multi === true), upsert: options.upsert === true, ...pick(options, ['arrayFilters', 'collation', 'hint'])};
    command = {update: collectionName, updates: [statement]};
    applyModifiers(command, {});
    break;
  }
  case 'deleteOne': case 'deleteMany': case 'remove': {
    kind = 'delete'; writes = true;
    needs(plain(first), `${method}() needs a filter. Use {} on purpose to match every document.`);
    const one = method === 'deleteOne' || (method === 'remove' && (second === true || object(second).justOne === true));
    command = {delete: collectionName, deletes: [{q: first, limit: one ? 1 : 0, ...pick(object(second), ['collation', 'hint'])}]};
    applyModifiers(command, {});
    break;
  }
  case 'findOneAndUpdate': case 'findOneAndReplace': case 'findOneAndDelete': {
    kind = 'findAndModify'; writes = true;
    needs(plain(first), `${method}() needs a filter.`);
    const options = object(method === 'findOneAndDelete' ? second : third);
    command = {findAndModify: collectionName, query: first, ...pick(options, ['sort', 'collation', 'hint', 'arrayFilters'])};
    if (method === 'findOneAndDelete') command.remove = true;
    else {
      needs(plain(second) || Array.isArray(second), `${method}() needs a filter and an update.`);
      Object.assign(command, {update: second, upsert: options.upsert === true, new: options.returnDocument === 'after' || options.returnNewDocument === true});
    }
    if (plain(options.projection)) command.fields = options.projection;
    applyModifiers(command, {});
    break;
  }
  case 'insertOne': case 'insertMany': case 'insert': {
    kind = 'insert'; writes = true; explainable = false;
    const documents = Array.isArray(first) ? first : [first];
    needs(documents.length && documents.every(plain), `${method}() needs a document, or an array of documents for insertMany().`);
    command = {insert: collectionName, documents, ordered: object(second).ordered !== false};
    applyModifiers(command, {});
    break;
  }
  case 'createIndex': {
    kind = 'createIndex'; writes = true; explainable = false;
    needs(plain(first) && Object.keys(first).length, 'createIndex() needs a key pattern, such as db.orders.createIndex({ customer: 1 }).');
    const options = object(second);
    const name = typeof options.name === 'string' && options.name ? options.name : Object.entries(first).map(([field, direction]) => `${field}_${direction}`).join('_');
    command = {createIndexes: collectionName, indexes: [{...options, key: first, name}]};
    applyModifiers(command, {});
    break;
  }
  case 'dropIndex': case 'dropIndexes':
    kind = 'dropIndex'; writes = true; explainable = false;
    needs(method === 'dropIndexes' || first !== undefined, 'dropIndex() needs an index name or key pattern.');
    command = {dropIndexes: collectionName, index: first === undefined ? '*' : first};
    applyModifiers(command, {});
    break;
  case 'getIndexes': case 'listIndexes':
    kind = 'listIndexes'; explainable = false;
    command = {listIndexes: collectionName};
    applyModifiers(command, {});
    break;
  default:
    throw new Error(`.${method}() is not supported by the visualizer. It can trace ${SUPPORTED}.`);
}

const database = db.getSiblingDB(databaseName);
const admin = db.getSiblingDB('admin');
const hello = database.hello();
const sharded = hello.msg === 'isdbgrid';
const listIndexes = () => {
  try {
    return database.runCommand({listIndexes: collectionName}).cursor.firstBatch.map(entry => ({name: entry.name, key: entry.key}));
  } catch (error) {
    return [];  // the collection does not exist
  }
};
// Server-wide counters; the difference between two snapshots shows what one command cost.
const snapshot = () => {
  if (sharded) return null;
  const status = admin.runCommand({serverStatus: 1, repl: 0, metrics: 0, locks: 0, network: 0, opcounters: 0, opLatencies: 0, tcmalloc: 0, transactions: 0});
  const engine = status.wiredTiger || {};
  const cache = engine.cache || {};
  const queues = (status.queues || {}).execution || engine.concurrentTransactions || {};
  const ticket = side => queues[side] ? {available: Number(queues[side].available), total: Number(queues[side].totalTickets)} : null;
  return {
    requested: Number(cache['pages requested from the cache']), read: Number(cache['pages read into cache']),
    cacheBytes: Number(cache['bytes currently in the cache']), cacheMax: Number(cache['maximum bytes configured']),
    faults: status.extra_info && status.extra_info.page_faults !== undefined ? Number(status.extra_info.page_faults) : null,
    tickets: {read: ticket('read'), write: ticket('write')},
  };
};
const checked = reply => {
  const problem = (reply.writeErrors && reply.writeErrors[0]) || reply.writeConcernError;
  if (problem) throw new Error(problem.errmsg || 'The write was rejected.');
  return reply;
};

const facts = {
  database: databaseName, collection: collectionName, method, kind, writes,
  version: db.version(), indexes: listIndexes(), documents: Number(database.runCommand({count: collectionName}).n),
  hello: {mongos: sharded, setName: hello.setName || null, primary: hello.primary || null, hosts: hello.hosts || []},
  shards: sharded ? admin.runCommand({listShards: 1}).shards.map(shard => shard._id) : [],
  command: kind === 'insert' ? {...command, documents: command.documents.length} : command,
};
if (explainable) {
  // For reads, explaining with executionStats is the real run. For writes it only plans the change.
  if (!writes) facts.before = snapshot();
  const started = Date.now();
  facts.explain = database.runCommand({explain: command, verbosity: 'executionStats', maxTimeMS: input.max_ms});
  facts.explainMs = Date.now() - started;
  if (!writes) facts.after = snapshot();
}
if (sharded && (kind === 'find' || kind === 'aggregate')) {
  // mongos reports what each shard returned before merging and limiting, so count the final result.
  const stages = kind === 'aggregate' ? command.pipeline : [{$match: command.filter}, ...['sort', 'skip', 'limit'].filter(key => command[key]).map(key => ({['$' + key]: command[key]}))];
  const counted = database.runCommand({aggregate: collectionName, pipeline: [...stages, {$count: 'n'}], cursor: {}, maxTimeMS: input.max_ms, ...pick(command, ['collation'])}).cursor.firstBatch;
  facts.merged = counted.length ? Number(counted[0].n) : 0;
}
if (writes || kind === 'listIndexes' || kind === 'count' || kind === 'distinct') {
  const measured = writes || !explainable;
  if (measured) facts.before = snapshot();
  const started = Date.now();
  const reply = checked(database.runCommand({...command, maxTimeMS: input.max_ms}));
  facts.runMs = Date.now() - started;
  if (measured) facts.after = snapshot();
  const batch = reply.cursor ? reply.cursor.firstBatch : null;
  const error = reply.lastErrorObject || null;
  facts.reply = {
    n: reply.n === undefined ? null : Number(reply.n),
    modified: reply.nModified === undefined ? null : Number(reply.nModified),
    upserted: Array.isArray(reply.upserted) ? reply.upserted.length : error && error.upserted !== undefined ? 1 : 0,
    values: Array.isArray(reply.values) ? reply.values.length : null,
    counted: kind !== 'count' ? null : batch ? (batch[0] ? Number(batch[0].n) : 0) : Number(reply.n),
    listed: kind === 'listIndexes' && batch ? batch.map(entry => ({name: entry.name, key: entry.key})) : null,
    found: error ? Number(error.n) : null,
  };
  if (kind === 'createIndex' || kind === 'dropIndex') facts.indexesAfter = listIndexes();
}
print(RESULT_PREFIX + EJSON.stringify(facts));
"""

# Loads the mock collections the visualizer's examples refer to. A collection that already
# holds documents is left alone, so data the user loaded under the same name is never replaced.
MOCK_DATA_SCRIPT = """
const database = db.getSiblingDB('demo');
const DAY = 86400000, base = Date.now();
const makers = {
  customers: index => ({customerId: index, name: `customer-${index}`, email: `customer${index}@example.com`, tier: ['bronze', 'silver', 'gold', 'platinum'][index % 4],
    region: ['EMEA', 'AMER', 'APAC'][index % 3], active: index % 10 !== 0, signupDate: new Date(base - (index % 1500) * DAY), lifetimeValue: (index * 37 % 5000) + 0.5}),
  orders: index => ({orderId: index, customer: `customer-${index % 1000}`, amount: (index % 500) + 0.99, status: ['new', 'paid', 'shipped', 'delivered', 'returned'][index % 5],
    createdAt: new Date(base - index * 60000), tags: ['demo', `tier-${index % 4}`], details: {sequence: index, source: 'demo-cluster-site'}}),
  iot_metrics: index => ({deviceId: `device-${index % 500}`, site: `site-${index % 20}`, ts: new Date(base - index * 1000), temperature: 15 + (index * 7 % 250) / 10,
    humidity: 30 + (index * 13 % 500) / 10, status: index % 97 === 0 ? 'alert' : 'ok'}),
};
const result = {loaded: [], skipped: []};
for (const dataset of input.datasets) {
  const collection = database.getCollection(dataset.name);
  const existing = collection.estimatedDocumentCount();
  if (existing > 0) {
    result.skipped.push({name: dataset.name, documents: existing});
    print(`Skipped demo.${dataset.name}: it already holds ${existing} document(s).`);
    continue;
  }
  const make = makers[dataset.name];
  for (let start = 0; start < dataset.documents; start += 1000) {
    const batch = [];
    for (let index = start; index < Math.min(start + 1000, dataset.documents); index++) batch.push(make(index));
    collection.insertMany(batch);
  }
  for (const index of dataset.indexes) collection.createIndex(index);
  result.loaded.push({name: dataset.name, documents: dataset.documents});
  print(`Loaded ${dataset.documents} documents into demo.${dataset.name}` + (dataset.indexes.length ? ` with ${dataset.indexes.length} index(es).` : ' with no secondary index.'));
}
print(RESULT_PREFIX + JSON.stringify(result));
"""

MOCK_DATASETS = [
    {"name": "customers", "documents": 10_000, "indexes": []},
    {"name": "orders", "documents": 50_000, "indexes": [{"customer": 1, "createdAt": -1}]},
    {"name": "iot_metrics", "documents": 100_000, "indexes": []},
]
LIVE_TIMEOUT_SECONDS = 45
LIVE_MAX_MS = 30_000
SCAN_STAGES = {"COLLSCAN", "IXSCAN", "COUNT_SCAN", "DISTINCT_SCAN", "IDHACK", "EXPRESS_IXSCAN", "EXPRESS_CLUSTERED_IXSCAN", "CLUSTERED_IXSCAN", "TEXT_MATCH", "GEO_NEAR_2D", "GEO_NEAR_2DSPHERE", "EOF"}
POINT_LOOKUPS = {"IDHACK", "EXPRESS_IXSCAN", "EXPRESS_CLUSTERED_IXSCAN", "CLUSTERED_IXSCAN"}
BLOCKING_OPERATORS = {"$group", "$sort", "$lookup", "$graphLookup", "$bucket", "$bucketAuto", "$facet", "$setWindowFields", "$sortByCount"}
NOT_TIMED = "not timed"


def _count(value, default: int = 0) -> int:
    """Read a number from explain output, which may arrive plain or as Extended JSON."""
    if isinstance(value, dict) and len(value) == 1:
        value = next(iter(value.values()))
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _shell_text(value, limit: int = 120) -> str:
    """Render a JSON value the way the shell prints it, shortened for display."""
    def render(item) -> str:
        if isinstance(item, dict):
            if len(item) == 1:
                key, inner = next(iter(item.items()))
                if key == "$oid":
                    return f"ObjectId('{inner}')"
                if key == "$date":
                    return f"ISODate('{inner}')" if isinstance(inner, str) else "ISODate(...)"
                if key in {"$numberLong", "$numberInt", "$numberDouble", "$numberDecimal"}:
                    return str(inner)
            return "{ " + ", ".join(f"{key}: {render(inner)}" for key, inner in item.items()) + " }" if item else "{}"
        if isinstance(item, list):
            return "[" + ", ".join(render(inner) for inner in item) + "]"
        if isinstance(item, str):
            return f"'{item}'"
        if isinstance(item, bool) or item is None:
            return {True: "true", False: "false", None: "null"}[item]
        return str(item)

    text = render(value)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _duration(milliseconds) -> str:
    return "under 1 ms" if milliseconds < 1 else f"{milliseconds:,.0f} ms"


def _size(byte_count) -> str:
    for unit, scale in (("GB", 1024**3), ("MB", 1024**2), ("KB", 1024)):
        if byte_count >= scale:
            return f"{byte_count / scale:,.1f} {unit}".replace(".0 ", " ")
    return f"{byte_count:,.0f} bytes"


def _plan_nodes(plan) -> list[dict]:
    """List the stages of a plan tree from the root (last to run) down to the scans."""
    if not isinstance(plan, dict):
        return []
    plan = plan.get("queryPlan", plan)  # the slot-based engine nests the readable plan here
    if not isinstance(plan, dict):
        return []
    nodes = [plan] if plan.get("stage") else []
    children = [plan.get("inputStage")] + list(plan.get("inputStages") or [])
    for child in children:
        nodes += _plan_nodes(child)
    return nodes


def _stage_only(node: dict) -> dict:
    return {key: value for key, value in node.items() if key not in {"inputStage", "inputStages", "slotBasedPlan"}}


def _explain_parts(explain: dict) -> list[dict]:
    """Flatten an explain document into one entry per server that planned the command.

    Explain output comes in several layouts: a plain plan, a pipeline whose first stage wraps
    the plan in $cursor, a mongos document listing a plan per shard, or a map of shards.
    """
    parts: list[dict] = []

    def add(shard, node: dict) -> None:
        stages = node.get("stages")
        wrapped = isinstance(stages, list) and stages and isinstance(stages[0], dict) and isinstance(stages[0].get("$cursor"), dict)
        source = stages[0]["$cursor"] if wrapped else node
        planner = source.get("queryPlanner") or {}
        winning = planner.get("winningPlan") or {}
        stats = source.get("executionStats") or {}
        if isinstance(winning.get("shards"), list):
            executed = {entry.get("shardName"): entry for entry in (stats.get("executionStages") or {}).get("shards") or []}
            for entry in winning["shards"]:
                name = entry.get("shardName")
                parts.append({"shard": name, "plan": entry.get("winningPlan") or {}, "rejected": len(entry.get("rejectedPlans") or []),
                              "stats": executed.get(name) or {}, "merge": winning.get("stage"), "pipeline": [], "optimization": None,
                              "version": entry.get("explainVersion") or node.get("explainVersion")})
            return
        parts.append({"shard": shard, "plan": winning, "rejected": len(planner.get("rejectedPlans") or []), "stats": stats, "merge": None,
                      "pipeline": [stage for stage in stages[1:] if isinstance(stage, dict)] if wrapped else [], "optimization": planner.get("optimizationTimeMillis"),
                      "version": node.get("explainVersion")})

    shards = explain.get("shards")
    if isinstance(shards, dict):
        for name, node in shards.items():
            if isinstance(node, dict):
                add(name, node)
    else:
        add(None, explain)
    return parts


def _live_stage(id_: str, label: str, detail: str, *, time_: str = NOT_TIMED, warn: bool = False, chips=(), explain=None) -> dict:
    return {"id": id_, "label": label, "detail": detail, "time": time_, "status": "warning" if warn else "success",
            "chips": [str(chip) for chip in chips if chip], "explain": explain if explain is not None else {}}


class _LiveTrace:
    """Turns the facts gathered from one real command into the stages and metrics the page draws.

    Every number and name comes from the server: explain("executionStats"), the command reply,
    hello, and serverStatus counters read before and after. Where the server reports nothing,
    for example how long queuing took, the stage says so instead of showing an invented value.
    """

    def __init__(self, query: str, facts: dict):
        self.query, self.facts = query, facts
        self.kind, self.method, self.writes = facts["kind"], facts["method"], bool(facts.get("writes"))
        self.collection = facts["collection"]
        self.namespace = f"{facts['database']}.{facts['collection']}"
        self.hello = facts.get("hello") or {}
        self.topology = "sharded" if self.hello.get("mongos") else "replica" if self.hello.get("setName") else "single"
        self.reply = facts.get("reply") or {}
        self.command = facts.get("command") or {}
        self.indexes = facts.get("indexes") or []
        explain = facts.get("explain") if isinstance(facts.get("explain"), dict) else {}
        self.parts = _explain_parts(explain) if explain else []
        self.nodes = _plan_nodes(self.parts[0]["plan"]) if self.parts else []
        self.scans = [node for part in self.parts for node in _plan_nodes(part["plan"]) if node.get("stage") in SCAN_STAGES]
        self.collection_scan = any(node["stage"] == "COLLSCAN" for node in self.scans)
        self.unselective = False  # set when an index was used but examined far more keys than it returned
        self.blocking_sort = any(node.get("stage") == "SORT" for part in self.parts for node in _plan_nodes(part["plan"]))

        top = explain.get("executionStats") if isinstance(explain.get("executionStats"), dict) else {}
        sources = [top] if "totalDocsExamined" in top else [part["stats"] for part in self.parts]
        self.keys = sum(_count(source.get("totalKeysExamined")) for source in sources)
        self.docs = sum(_count(source.get("totalDocsExamined")) for source in sources)
        if "nReturned" in top:
            self.produced = _count(top["nReturned"])
        else:
            self.produced = sum(_count((part["pipeline"][-1] if part["pipeline"] else part["stats"]).get("nReturned")) for part in self.parts)
        if facts.get("merged") is not None:
            self.produced = _count(facts["merged"])
        timings = [_count(top.get("executionTimeMillis"), -1)] + [
            _count(source.get(key), -1)
            for part in self.parts
            for source, key in [(part["stats"], "executionTimeMillis")] + [(stage, "executionTimeMillisEstimate") for stage in part["pipeline"][-1:]]
        ]
        self.server_ms = max(timings) if max(timings) >= 0 else None
        slot_based = any(str(part["version"]) == "2" or "slotBasedPlan" in part["plan"] or "queryPlan" in part["plan"] for part in self.parts)
        self.engine = ("SBE" if slot_based else "classic") if self.parts else "n/a"

        before, after = facts.get("before") or {}, facts.get("after") or {}
        self.cache = None
        if before.get("requested") is not None and after.get("requested") is not None:
            requested = max(0, _count(after["requested"]) - _count(before["requested"]))
            read = min(requested, max(0, _count(after.get("read")) - _count(before.get("read"))))
            self.cache = {"requested": requested, "read": read, "hits": requested - read, "bytes": _count(after.get("cacheBytes")), "max": _count(after.get("cacheMax"))}
        self.faults = max(0, _count(after["faults"]) - _count(before["faults"])) if before.get("faults") is not None and after.get("faults") is not None else None
        self.tickets = (before.get("tickets") or {}).get("write" if self.writes else "read")
        if self.tickets and (self.tickets.get("total") is None or self.tickets.get("available") is None):
            self.tickets = None

    # ---- shared stages -------------------------------------------------

    def target(self) -> str:
        host = self.facts.get("host") or "the server"
        if self.topology == "sharded":
            return f"mongos {host}"
        if self.topology == "replica":
            return f"{self.hello.get('primary') or host}, the primary of replica set {self.hello['setName']}"
        return f"the standalone mongod {host}"

    def queue(self) -> dict:
        side = "write" if self.writes else "read"
        detail = f"Command received by {self.target()}"
        chips = [f"MongoDB {self.facts.get('version', '')}".strip(), self.namespace]
        if self.tickets:
            detail += f"; {self.tickets['available']} of {self.tickets['total']} {side} tickets were free"
            chips.insert(0, f"{side} tickets: {self.tickets['available']} / {self.tickets['total']}")
        elif self.topology == "sharded":
            detail += "; execution tickets are held by each shard, not by mongos"
        return _live_stage("queue", "Connection & queuing", detail, chips=chips, explain={"command": self.command, "tickets": self.tickets})

    def routing(self) -> dict:
        if self.topology == "single":
            return _live_stage("routing", "Targeting & routing", f"No routing step: a standalone mongod serves {self.namespace} directly",
                               chips=["standalone"], explain={"topology": "standalone"})
        if self.topology == "replica":
            hosts, primary = self.hello.get("hosts") or [], self.hello.get("primary")
            action = "writes always run on" if self.writes else "read preference primary sends this read to"
            return _live_stage("routing", "Targeting & routing", f"Replica set {self.hello['setName']}: {action} the primary, {primary}",
                               chips=[f"replica set {self.hello['setName']}", f"{len(hosts)} member(s)", "primary"],
                               explain={"setName": self.hello["setName"], "primary": primary, "hosts": hosts})
        every = self.facts.get("shards") or []
        targeted = sorted({part["shard"] for part in self.parts if part["shard"]})
        merge = next((part["merge"] for part in self.parts if part["merge"]), None)
        if targeted:
            detail = f"mongos sent the command to {len(targeted)} of {len(every)} shard(s): {', '.join(targeted)}"
            if len(targeted) > 1:
                detail += "; their results are merged on the way back (scatter-gather)"
        else:
            detail = f"mongos forwards the command to every shard that holds {self.namespace} ({len(every)} shard(s) in the cluster)"
        return _live_stage("routing", "Targeting & routing", detail, warn=len(targeted) > 1, chips=[merge, *targeted],
                           explain={"mergeStage": merge, "shardsTargeted": targeted, "shardsInCluster": every})

    def plan_chain(self, part: dict) -> str:
        return " → ".join(node["stage"] for node in reversed(_plan_nodes(part["plan"])))

    def plan(self) -> dict:
        part = self.parts[0]
        chain = self.plan_chain(part) or "no plan stages reported"
        detail = f"The {self.engine} engine chose {chain}"
        detail += f" and rejected {part['rejected']} other plan(s)" if part["rejected"] else "; it was the only candidate plan"
        readable = part["plan"].get("queryPlan", part["plan"])
        if isinstance(readable, dict) and readable.get("isCached") is True:
            detail += "; the plan came from the plan cache"
        others = [f"{other['shard']}: {self.plan_chain(other)}" for other in self.parts[1:] if self.plan_chain(other) != chain]
        if others:
            detail += "; " + "; ".join(others)
        optimization = part.get("optimization")
        return _live_stage("plan", "Plan evaluation", detail, time_=_duration(_count(optimization)) if optimization is not None else NOT_TIMED,
                           warn=self.flagged_scan(), chips=[self.engine, chain, f"{part['rejected']} rejected plan(s)"],
                           explain={"winningPlan": readable, "rejectedPlans": part["rejected"]})

    def executed(self, stage_name: str) -> dict:
        """Return the run-time statistics the server recorded for one plan stage, when it reports them."""
        for part in self.parts:
            for node in _plan_nodes(part["stats"].get("executionStages")):
                if node.get("stage") == stage_name:
                    return _stage_only(node)
        return {}

    def access(self, stage_id: str = "index", index_label: str = "Index navigation") -> dict:
        if not self.scans:
            return _live_stage(stage_id, "Data access", "The plan reports no scan stage for this command", explain={})
        first = self.scans[0]
        kinds = list(dict.fromkeys(node["stage"] for node in self.scans))
        ran = self.executed(first["stage"])
        estimate = ran.get("executionTimeMillisEstimate")
        time_ = NOT_TIMED if estimate is None else "under 1 ms" if _count(estimate) < 1 else f"about {_duration(_count(estimate))}"
        explain = {**_stage_only(first), **ran}
        if self.collection_scan:
            return _live_stage(stage_id, "Collection scan", f"COLLSCAN: no index was used, so MongoDB read {self.docs:,} document(s) of {self.namespace} one after another",
                               time_=time_, warn=self.flagged_scan(), chips=["COLLSCAN", f"{self.docs:,} documents examined", "no index"], explain=explain)
        if first["stage"] == "EOF":
            return _live_stage(stage_id, "Data access", f"{self.namespace} does not exist, so there was nothing to read", chips=["EOF"], explain=explain)
        if first["stage"] in POINT_LOOKUPS and first.get("indexName") in (None, "_id_"):
            return _live_stage(stage_id, index_label, f"{first['stage']}: a direct lookup by _id, the shortest path to one document",
                               time_=time_, chips=[first["stage"], f"{self.keys:,} key(s) examined"], explain=explain)
        described = list(dict.fromkeys(f"{node['stage']} on index {node.get('indexName', '?')} {_shell_text(node.get('keyPattern') or {}, 60)}" for node in self.scans))
        detail = f"{'; '.join(described)}: {self.keys:,} key(s) examined"
        bounds = first.get("indexBounds")
        if isinstance(bounds, dict) and bounds and all(isinstance(ranges, list) for ranges in bounds.values()):
            text = ", ".join(f"{field} {' or '.join(str(item) for item in ranges)}" for field, ranges in bounds.items())
            detail += f" within bounds {text if len(text) <= 110 else text[:109] + '…'}"
        names = list(dict.fromkeys(str(node.get("indexName")) for node in self.scans if node.get("indexName")))
        return _live_stage(stage_id, index_label, detail, time_=time_, chips=[*kinds, *(f"index: {name}" for name in names), f"{self.keys:,} key(s) examined"], explain=explain)

    def cache_stage(self) -> dict:
        if not self.cache:
            reason = "WiredTiger cache counters are kept by each shard and are not reported through mongos" if self.topology == "sharded" else "This server did not report WiredTiger cache counters"
            return _live_stage("cache", "Cache vs. disk", reason, chips=["not available"], explain={})
        cache = self.cache
        if cache["requested"]:
            detail = f"{cache['requested']:,} page request(s) on this server while the command ran: {cache['hits']:,} answered from the WiredTiger cache, {cache['read']:,} read from disk"
        else:
            detail = "No new WiredTiger page requests were recorded while the command ran"
        return _live_stage("cache", "Cache vs. disk", detail, warn=cache["read"] > 12,
                           chips=[f"{cache['hits']:,} cache hits", f"{cache['read']:,} disk reads", f"hit ratio {self.hit_ratio()}", f"cache {_size(cache['bytes'])} of {_size(cache['max'])}"],
                           explain={"scope": "server-wide WiredTiger counters read before and after the command", "pagesRequestedFromCache": cache["requested"],
                                    "pagesReadIntoCache": cache["read"], "bytesCurrentlyInCache": cache["bytes"], "maximumBytesConfigured": cache["max"]})

    def hit_ratio(self) -> str:
        if not self.cache or not self.cache["requested"]:
            return "n/a"
        return f"{100 * self.cache['hits'] / self.cache['requested']:.1f}%"

    def processing(self) -> dict:
        others = [node for node in reversed(self.nodes) if node["stage"] not in SCAN_STAGES]
        chain = " → ".join(node["stage"] for node in others)
        detail = chain or "Nothing more to do: the scan output is returned as it is"
        sort = self.executed("SORT") if self.blocking_sort else {}
        if self.blocking_sort:
            detail += "; SORT is a blocking in-memory sort"
            if sort.get("totalDataSizeSorted") is not None:
                detail += f" of {_size(_count(sort['totalDataSizeSorted']))}"
            if sort.get("usedDisk"):
                detail += " that spilled to disk"
        return _live_stage("pipeline", "Result processing", detail, warn=self.blocking_sort, chips=[node["stage"] for node in others] or ["no extra stages"],
                           explain={"stages": [{**_stage_only(node), **self.executed(node["stage"])} for node in others]})

    def durability(self) -> dict:
        if self.topology == "single":
            detail, chips = "Written to the WiredTiger journal; a standalone has no oplog and no replicas", ["journal", "no oplog"]
        elif self.topology == "replica":
            others = max(0, len(self.hello.get("hosts") or []) - 1)
            detail, chips = f"Written to the journal and the oplog on the primary; {others} other member(s) of {self.hello['setName']} replicate it from the oplog", ["journal", "oplog", f"{others} replica(s)"]
        else:
            detail, chips = "Written to the journal and oplog of the shard that owns the data; that shard's replicas copy it from the oplog", ["journal", "oplog"]
        return _live_stage("durability", "Journal & replication", detail, chips=chips, explain={"topology": self.topology})

    def acknowledged(self, summary: str) -> dict:
        return _live_stage("ack", "Write acknowledgement", f"The server acknowledged the command: {summary}", time_=self.round_trip(), chips=["acknowledged", summary], explain={"reply": self.reply})

    def round_trip(self) -> str:
        return _duration(self.facts["runMs"]) if self.facts.get("runMs") is not None else NOT_TIMED

    def returned_stage(self, detail: str, chips=()) -> dict:
        elapsed = _duration(self.server_ms) if self.server_ms is not None else self.round_trip()
        return _live_stage("cursor", "Result return", detail, time_=elapsed, chips=chips, explain={"reply": self.reply} if self.reply else {"nReturned": self.produced})

    # ---- findings ------------------------------------------------------

    def filter(self) -> dict:
        command = self.command
        if self.kind == "update":
            found = (command.get("updates") or [{}])[0].get("q")
        elif self.kind == "delete":
            found = (command.get("deletes") or [{}])[0].get("q")
        elif "pipeline" in command:
            found = next((stage["$match"] for stage in command["pipeline"][:1] if isinstance(stage, dict) and "$match" in stage), {})
        else:
            found = command.get("filter", command.get("query"))
        return found if isinstance(found, dict) else {}

    def filter_fields(self) -> list[str]:
        fields = [field for field in self.filter() if not field.startswith("$")]
        if self.kind == "distinct" and self.command.get("key") not in fields:
            fields.append(self.command["key"])
        return fields

    def flagged_scan(self) -> bool:
        """A collection scan is a problem only when the command was looking for particular documents."""
        return self.collection_scan and bool(self.filter_fields())

    def finding(self, purpose: str, amount: int, noun: str = "") -> str:
        if not self.scans:
            return "The server reported no scan for this command."
        if self.scans[0]["stage"] == "EOF":
            return f"{self.namespace} does not exist, so nothing was read."
        sort_note = " The SORT stage sorted in memory; an index that matches the sort order removes that work." if self.blocking_sort else ""
        if self.collection_scan:
            fields = self.filter_fields()
            if not fields:
                return f"All {self.docs:,} document(s) were read because the command has no filter. That is expected for a full read.{sort_note}"
            return f"Collection scan: MongoDB examined {self.docs:,} document(s) to {purpose} {amount:,}{noun}. Try {self.suggested_index()} and run the command again.{sort_note}"
        names = list(dict.fromkeys(str(node.get("indexName")) for node in self.scans if node.get("indexName")))
        used = f"Index {', '.join(names)} was used" if names else f"{self.scans[0]['stage']} was used"
        text = f"{used}: {self.keys:,} key(s) and {self.docs:,} document(s) examined to {purpose} {amount:,}{noun}."
        if self.keys > 1000 and self.keys > 10 * max(amount, 1):
            self.unselective = True
            text += " The index narrows the search only partly: far more keys were examined than results produced."
        return text + sort_note

    def suggested_index(self) -> str:
        return f"db.{self.collection}.createIndex({{ {', '.join(f'{field}: 1' for field in self.filter_fields())} }})"

    def findings(self, amount: int, result_label: str, elapsed: str, from_server: bool, outcome: str) -> list[dict]:
        """Summarise the whole run for the final stage: what happened, how well, and what to try next.

        Each entry has a level the page turns into a tag: good, warn, info or next.
        """
        items: list[dict] = []

        def add(level: str, text: str) -> None:
            items.append({"level": level, "text": text})

        timing = "measured by the server" if from_server else "round trip, measured by the site"
        add("info", f"Outcome: {self.method} on {self.namespace}. {result_label}: {amount:,}. Time: {elapsed} ({timing}).")
        if self.parts and self.scans:
            first = self.scans[0]
            names = list(dict.fromkeys(str(node.get("indexName")) for node in self.scans if node.get("indexName")))
            if first["stage"] == "EOF":
                add("info", f"Access path: {self.namespace} does not exist, so nothing was read.")
            elif self.flagged_scan():
                per_result = f", about {self.docs // amount:,} examined for each result" if amount and self.docs > amount else ""
                add("warn", f"Access path: collection scan (COLLSCAN), no index used. {self.docs:,} document(s) examined for {amount:,} result(s){per_result}.")
            elif self.collection_scan:
                add("info", f"Access path: full collection scan of {self.docs:,} document(s), expected because the command has no filter.")
            else:
                via = f"index {', '.join(names)} ({first['stage']})" if names else first["stage"]
                text = f"Access path: {via}. {self.keys:,} key(s) and {self.docs:,} document(s) examined for {amount:,} result(s)."
                if self.docs == 0 and self.keys:
                    text += " No documents were fetched: the index alone answered the command."
                if self.unselective:
                    text += " The index is not selective for this filter: far more keys were examined than results produced."
                add("warn" if self.unselective else "good", text)
            part = self.parts[0]
            rejected = f"{part['rejected']} other plan(s) rejected" if part["rejected"] else "no competing plan"
            add("info", f"Planner: {self.engine} engine chose {self.plan_chain(part) or 'a plan it did not describe'}; {rejected}.")
            sorts = bool(self.command.get("sort")) or any(isinstance(stage, dict) and "$sort" in stage for stage in self.command.get("pipeline") or [])
            if self.blocking_sort:
                add("warn", "Sort: done in memory by a SORT stage. An index in the sort order would remove that step.")
            elif self.command.get("sort"):
                add("good", "Sort: no separate sort step; the index already returns documents in the requested order.")
            elif sorts:
                add("info", "Sort: the pipeline's $sort ran inside the aggregation stage.")
        elif not self.parts and self.kind != "insert":
            add("info", outcome)
        if self.kind == "insert":
            add("info", f"Index upkeep: each inserted document also added an entry to {max(1, len(self.indexes))} index(es).")
        if self.topology == "replica":
            add("info", f"Routing: ran on the primary, {self.hello.get('primary')}, of replica set {self.hello['setName']}.")
        elif self.topology == "sharded":
            targeted = sorted({part["shard"] for part in self.parts if part["shard"]})
            if len(targeted) > 1:
                add("warn", f"Routing: {len(targeted)} shards were queried and their results merged (scatter-gather). A filter on the shard key lets mongos target one shard.")
            elif targeted:
                add("info", f"Routing: mongos targeted one shard, {targeted[0]}, of {len(self.facts.get('shards') or [])}.")
        if self.cache and self.cache["requested"]:
            add("warn" if self.cache["read"] > 12 else "info",
                f"Cache: {self.cache['hits']:,} of {self.cache['requested']:,} page request(s) served from memory ({self.hit_ratio()}); {self.cache['read']:,} read from disk. These counters cover the whole server.")
        if self.writes:
            add("info", f"Durability: {self.durability()['detail'][0].lower()}{self.durability()['detail'][1:]}.")
        if self.flagged_scan():
            add("next", f"Next step: run {self.suggested_index()}, then repeat this command and compare.")
        elif self.kind == "createIndex" and amount:
            add("next", "Next step: run the query this index is for. The planner should now choose it.")
        return items

    # ---- assembly ------------------------------------------------------

    def build(self) -> dict:
        builder = {"find": self.find, "aggregate": self.aggregate, "count": self.count, "distinct": self.distinct, "update": self.update, "delete": self.delete,
                   "findAndModify": self.find_and_modify, "insert": self.insert, "createIndex": self.create_index, "dropIndex": self.drop_index, "listIndexes": self.list_indexes}[self.kind]
        category, stages, warning, numbers, labels = builder()
        side = "Write" if self.writes else "Read"
        from_server = self.server_ms is not None and not self.writes
        elapsed = _duration(self.server_ms) if from_server else self.round_trip()
        metrics = {
            "elapsed": elapsed, "keys": numbers[0], "examined": numbers[1], "returned": numbers[2],
            "cache": self.cache["hits"] if self.cache else 0, "disk": self.cache["read"] if self.cache else 0, "memory": "n/a",
            "tickets": self.tickets["available"] if self.tickets else "n/a", "hitRatio": self.hit_ratio(), "faults": self.faults if self.faults is not None else "n/a",
            "cachePool": f"cache pool: {_size(self.cache['max'])}" if self.cache and self.cache["max"] else "cache pool: per shard",
        }
        labels = {"elapsed": "Elapsed (server)" if from_server else "Elapsed (round trip)", "tickets": f"{side} tickets free", "hitRatio": "Cache hit ratio", "faults": "Page faults", **labels}
        if self.flagged_scan():
            title = "Scan warning"
        elif not self.scans:
            title = "Result"
        elif self.scans[0]["stage"] == "EOF":
            title = "Nothing to read"
        elif self.blocking_sort or self.unselective:
            title = "Plan to review"
        else:
            title = "Full read" if self.collection_scan else "Healthy plan"
        return {"source": "live", "query": self.query, "command": self.method, "category": category, "engine": self.engine, "namespace": self.namespace,
                "stages": stages, "metrics": metrics, "metricLabels": labels, "warning": warning, "collectionScan": self.flagged_scan(),
                "warningTitle": title, "attention": title in {"Scan warning", "Plan to review"},
                "findings": self.findings(numbers[2], labels["returned"], elapsed, from_server, warning),
                "summary": f"{labels['returned']}: {numbers[2]:,}; {labels['examined'].lower()}: {numbers[1]:,}; {elapsed}"}

    def find(self):
        stages = [self.queue(), self.routing(), self.plan(), self.access(), self.cache_stage(), self.processing(),
                  self.returned_stage(f"{self.produced:,} document(s) returned to the client", [f"{self.produced:,} document(s)"])]
        return "read", stages, self.finding("return", self.produced), (self.keys, self.docs, self.produced), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs returned"}

    def aggregate(self):
        operators = [next(iter(stage)) for stage in self.command.get("pipeline") or [] if isinstance(stage, dict) and stage]
        blocking = [operator for operator in operators if operator in BLOCKING_OPERATORS]
        later = [f"{next((key for key in stage if key.startswith('$')), '?')}: {_count(stage['nReturned']):,} out" for stage in (self.parts[0]["pipeline"] if self.parts else []) if "nReturned" in stage]
        detail = f"{' → '.join(operators) or 'an empty pipeline'}: {self.produced:,} result document(s)"
        if blocking:
            detail += f"; blocking: {', '.join(dict.fromkeys(blocking))} (each needs all of its input before it produces output)"
        pipeline = _live_stage("aggregate", "Aggregation pipeline", detail, warn=bool(blocking) and self.flagged_scan(), chips=later or operators, explain={"pipeline": self.command.get("pipeline")})
        stages = [self.queue(), self.routing(), self.plan(), self.access(index_label="Source stage scan"), self.cache_stage(), pipeline,
                  self.returned_stage(f"{self.produced:,} document(s) returned to the client", [f"{self.produced:,} document(s)"])]
        return "aggregate", stages, self.finding("produce", self.produced), (self.keys, self.docs, self.produced), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs returned"}

    def count(self):
        counted = _count(self.reply.get("counted"))
        tally = _live_stage("count", "Tally", f"{counted:,} matching document(s) counted after examining {self.keys:,} key(s) and {self.docs:,} document(s)",
                            chips=[f"count: {counted:,}", "COUNT_SCAN" if any(node["stage"] == "COUNT_SCAN" for node in self.scans) else "counted from the scan output"], explain={"n": counted})
        stages = [self.queue(), self.routing(), self.plan(), self.access(index_label="Count execution"), tally,
                  self.returned_stage(f"The count, {counted:,}, returned to the client as a single number", [f"{counted:,}"])]
        return "read", stages, self.finding("count", counted), (self.keys, self.docs, counted), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Count result"}

    def distinct(self):
        values = _count(self.reply.get("values"))
        key = self.command.get("key")
        stages = [self.queue(), self.routing(), self.plan(), self.access("distinct", "Distinct scan"),
                  self.returned_stage(f"{values:,} distinct value(s) of {key} returned to the client", [f"{values:,} value(s)"])]
        return "read", stages, self.finding("find", values, f" distinct value(s) of {key}"), (self.keys, self.docs, values), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Distinct values"}

    def update(self):
        matched, modified, upserted = _count(self.reply.get("n")), _count(self.reply.get("modified")), _count(self.reply.get("upserted"))
        summary = f"{matched:,} matched, {modified:,} modified" + (f", {upserted:,} inserted by upsert" if upserted else "")
        change = _live_stage("modify", "Apply modification", f"{summary} in {self.namespace}", time_=self.round_trip(), chips=[f"{matched:,} matched", f"{modified:,} modified"], explain={"reply": self.reply})
        stages = [self.queue(), self.routing(), self.plan(), self.access(), change, self.durability(), self.acknowledged(summary)]
        return "write", stages, self.finding("modify", modified), (self.keys, self.docs, modified), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs modified"}

    def delete(self):
        removed = _count(self.reply.get("n"))
        change = _live_stage("remove", "Remove documents", f"{removed:,} document(s) removed from {self.namespace}", time_=self.round_trip(), chips=[f"{removed:,} removed"], explain={"reply": self.reply})
        stages = [self.queue(), self.routing(), self.plan(), self.access(), change, self.durability(), self.acknowledged(f"{removed:,} deleted")]
        return "write", stages, self.finding("delete", removed), (self.keys, self.docs, removed), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs deleted"}

    def find_and_modify(self):
        found = _count(self.reply.get("found"))
        removing = bool(self.command.get("remove"))
        action = "removed" if removing else "inserted by upsert" if self.reply.get("upserted") and not found else "modified"
        summary = f"{max(found, _count(self.reply.get('upserted'))):,} document(s) {action}"
        change = _live_stage("remove" if removing else "modify", "Remove document" if removing else "Apply modification", f"{self.namespace}: {summary}; the document is sent back to the client",
                             time_=self.round_trip(), chips=[summary], explain={"reply": self.reply})
        stages = [self.queue(), self.routing(), self.plan(), self.access(), change, self.durability(), self.acknowledged(summary)]
        return "write", stages, self.finding("change", found), (self.keys, self.docs, found), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Docs deleted" if removing else "Docs modified"}

    def insert(self):
        inserted = _count(self.reply.get("n"))
        index_count = max(1, len(self.indexes))
        stages = [
            self.queue(), self.routing(),
            _live_stage("validate", "Document validation", f"{inserted:,} document(s) checked as valid BSON; a document without _id gets one before it is stored", chips=[f"{inserted:,} document(s)"], explain={"documents": inserted}),
            _live_stage("write", "Storage engine write", f"{inserted:,} document(s) stored in {self.namespace}; each one also adds an entry to {index_count} index(es)", time_=self.round_trip(),
                        chips=[f"{inserted:,} inserted", f"{index_count} index(es) updated"], explain={"reply": self.reply, "indexes": [index["name"] for index in self.indexes] or ["_id_"]}),
            self.durability(), self.acknowledged(f"{inserted:,} inserted"),
        ]
        warning = f"{inserted:,} document(s) inserted into {self.namespace} and acknowledged by {self.target()}."
        return "write", stages, warning, (inserted * index_count, inserted, inserted), {"keys": "Index entries added", "examined": "Documents sent", "returned": "Documents inserted"}

    def create_index(self):
        spec = (self.command.get("indexes") or [{}])[0]
        name, key = spec.get("name"), _shell_text(spec.get("key") or {}, 80)
        existed = any(index["name"] == name for index in self.indexes)
        documents = _count(self.facts.get("documents"))
        after = self.facts.get("indexesAfter") or []
        if existed:
            scan = _live_stage("scan", "Collection scan for keys", f"Index {name} already exists on {self.namespace}, so no documents were read", chips=["already exists"], explain={"name": name})
            build = _live_stage("buildindex", "External sort & B-tree build", "Nothing to build: the existing index is kept as it is", chips=["no build"], explain={"name": name})
            warning = f"Index {name} already exists on {self.namespace}; nothing changed."
        else:
            scan = _live_stage("scan", "Collection scan for keys", f"All {documents:,} existing document(s) of {self.namespace} read to extract keys for {key}", chips=[f"{documents:,} document(s) scanned", key], explain={"documents": documents, "key": spec.get("key")})
            build = _live_stage("buildindex", "External sort & B-tree build", f"Keys sorted and written as the B-tree of index {name}; the whole build took {self.round_trip()}", time_=self.round_trip(),
                                chips=[name, self.round_trip()], explain={"index": spec})
            warning = f"Index {name} created on {self.namespace} after reading {documents:,} document(s). Run your query again to see whether the planner uses it."
        stages = [self.queue(), self.routing(), scan, build,
                  _live_stage("commit", "Catalog commit", f"{self.namespace} now has {len(after)} index(es): {', '.join(index['name'] for index in after)}", chips=[f"{len(after)} index(es)"], explain={"indexes": after}),
                  self.acknowledged("index already existed" if existed else f"index {name} created")]
        scanned = 0 if existed else documents
        return "index-build", stages, warning, (scanned, scanned, 0 if existed else 1), {"keys": "Docs read for keys", "examined": "Docs scanned", "returned": "Indexes created"}

    def drop_index(self):
        after = {index["name"] for index in self.facts.get("indexesAfter") or []}
        dropped = [index["name"] for index in self.indexes if index["name"] not in after]
        names = ", ".join(dropped) or "none"
        stages = [
            self.queue(), self.routing(),
            _live_stage("catalog", "Catalog lookup", f"{len(self.indexes)} index(es) found on {self.namespace}; selected for removal: {names}", chips=[f"{len(self.indexes)} index(es) before"], explain={"indexes": self.indexes}),
            _live_stage("drop", "Remove B-trees", f"{len(dropped)} index B-tree(s) removed: {names}. The _id index is never dropped", time_=self.round_trip(), chips=dropped or ["nothing dropped"], explain={"dropped": dropped}),
            _live_stage("commit", "Catalog commit", f"{self.namespace} now has {len(after)} index(es); cached plans for the collection are discarded", chips=[f"{len(after)} index(es) left"], explain={"indexes": sorted(after)}),
            self.acknowledged(f"{len(dropped)} index(es) dropped"),
        ]
        warning = f"Dropped {names} from {self.namespace}. Queries that used {'it' if len(dropped) == 1 else 'them'} now need another index or a collection scan." if dropped else f"No index was dropped from {self.namespace}."
        return "index-drop", stages, warning, (0, 0, len(dropped)), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Indexes dropped"}

    def list_indexes(self):
        listed = self.reply.get("listed") or []
        names = ", ".join(index["name"] for index in listed) or "none"
        stages = [
            self.queue(), self.routing(),
            _live_stage("catalog", "Catalog lookup", f"{len(listed)} index definition(s) read from the catalog entry of {self.namespace}; no documents or index B-trees are touched", time_=self.round_trip(),
                        chips=[f"{len(listed)} index(es)"], explain={"indexes": listed}),
            self.returned_stage(f"{len(listed)} index definition(s) returned to the client: {names}", [index["name"] for index in listed]),
        ]
        return "catalog-read", stages, f"{self.namespace} has {len(listed)} index(es): {names}.", (0, 0, len(listed)), {"keys": "Keys examined", "examined": "Docs examined", "returned": "Indexes listed"}


def live_trace(query: str, connection: str) -> dict:
    """Run a shell command on the live cluster and describe what MongoDB really did with it."""
    target = urlparse(connection)
    add_log(f"> visualizer: {query}")
    facts = run_mongosh_script(connection, VISUALIZE_SCRIPT, {"query": query, "database": target.path.lstrip("/") or "demo", "max_ms": LIVE_MAX_MS},
                               announce=False, timeout=LIVE_TIMEOUT_SECONDS)
    facts["host"] = target.netloc
    return _LiveTrace(query, facts).build()


def simulated_trace(query: str) -> dict:
    """Simulate a command without any server, and summarise the simulated run for the final stage."""
    trace = query_trace(query)
    metrics, labels = trace["metrics"], trace.get("metricLabels") or {}
    findings = [
        {"level": "info", "text": "Simulated run: nothing was sent to a server, so every number here is illustrative."},
        {"level": "info", "text": f"Outcome: {trace['command']} ({trace['category']}). {labels.get('returned', 'Docs returned')}: {metrics['returned']:,}. "
                                  f"{labels.get('examined', 'Docs examined')}: {metrics['examined']:,}. Time: {metrics['elapsed']}."},
        {"level": "warn" if trace["collectionScan"] else "good", "text": ("Access path: " if trace["category"] in {"read", "aggregate"} else "Note: ") + trace["warning"]},
    ]
    # The access path line already covers a collection scan, so its planning and scan stages are not repeated.
    covered = {"plan", "index", "distinct", "count"} if trace["collectionScan"] else set()
    findings += [{"level": "warn", "text": f"{stage['label']}: {stage['detail'].rstrip('.')}."} for stage in trace["stages"] if stage["status"] == "warning" and stage["id"] not in covered]
    findings.append({"level": "next", "text": "Next step: for measured numbers, run this on a real cluster. Create one in Cluster lab and set Run on to Live cluster."})
    return {**trace, "source": "simulation", "findings": findings}


def visualize(query: str, mode: str = "") -> dict:
    """Trace a command on the live cluster or simulate it.

    `mode` is "live", "simulation", or empty to use the live cluster whenever one is running.
    """
    with LOCK:
        connection = STATE["connection"]
    if mode == "simulation" or (not mode and not connection):
        return simulated_trace(query)
    if not connection:
        raise ValueError("No cluster is running. Create one in Cluster lab, or switch Run on to Simulation.")
    return live_trace(query, connection)


def list_collections() -> dict:
    """Report the collections of the demo database with their document counts."""
    with LOCK:
        connection = STATE["connection"]
    if not connection:
        return {"live": False, "collections": []}
    script = "const d = db.getSiblingDB('demo'); print(JSON.stringify(d.getCollectionNames().filter(n => !n.startsWith('system.')).sort().map(n => ({name: n, documents: d.getCollection(n).estimatedDocumentCount()}))))"
    try:
        result = subprocess.run(["mongosh", connection, "--quiet", "--eval", script], capture_output=True, text=True, timeout=15)
        return {"live": True, "collections": json.loads(result.stdout.strip().splitlines()[-1])}
    except (subprocess.TimeoutExpired, ValueError, IndexError):
        return {"live": True, "collections": [], "error": "The collections could not be listed."}


def load_mock_data() -> None:
    try:
        connection = live_connection("loading mock data")
        started = "Loading mock data (customers, orders, iot_metrics) into the demo database..."
        with LOCK:
            STATE.update(status="working", message=started)
        add_log(started)
        result = run_mongosh_script(connection, MOCK_DATA_SCRIPT, {"datasets": MOCK_DATASETS})
        loaded, skipped = result.get("loaded", []), result.get("skipped", [])
        parts = []
        if loaded:
            parts.append("loaded " + ", ".join(f"{entry['name']} ({entry['documents']:,})" for entry in loaded))
        if skipped:
            parts.append("kept existing " + ", ".join(entry["name"] for entry in skipped))
        finished = "Mock data: " + "; ".join(parts) + "."
        with LOCK:
            STATE.update(status="ready", message=finished)
        add_log(finished)
    except Exception as error:
        add_log(f"ERROR: {error}")
        with LOCK:
            STATE.update(status="error", message=str(error))


def reattach_cluster() -> None:
    """Reconnect to a demo cluster that is still running from before this server started.

    The connection is kept only in memory, so without this a restarted site would treat a
    running cluster as absent. mlaunch records the layout it started in its data directory.
    """
    try:
        startup = json.loads((DATA_DIR / ".mlaunch_startup").read_text())
        arguments = startup["parsed_args"]
        ports = sorted(int(port) for port in startup["startup_info"])
        first = int(arguments["port"])
    except (OSError, ValueError, KeyError, TypeError):
        return
    if not ports or ports_available(first, 1):
        return
    topology = "sharded" if arguments.get("sharded") else "replica" if arguments.get("replicaset") else "single"
    connection = f"mongodb://127.0.0.1:{first}/demo" + (f"?replicaSet={arguments.get('name') or 'replset'}" if topology == "replica" else "")
    with LOCK:
        STATE.update(status="ready", message="Reconnected to the demo cluster that was already running.", connection=connection, topology=topology, ports=ports)
    add_log(f"Reconnected to the running demo cluster: mongosh {connection}")


def create_cluster(payload: dict) -> None:
    try:
        config = validate(payload)
        with LOCK:
            STATE.update(status="working", message="Preparing local dependencies...", logs=[], connection="", topology=config["topology"], ports=[])
        mlaunch = install_dependencies()
        binary_path = M_DIR / config["version"] / "bin"
        if not binary_path.exists():
            with LOCK:
                STATE["message"] = f"Downloading MongoDB {config['version']}..."
            # m prompts before a download, but this background web operation has no stdin.
            run(["m", config["version"]], environment={"M_CONFIRM": "0"})
        if not binary_path.exists():
            raise RuntimeError(f"MongoDB {config['version']} was not installed where m expected it: {binary_path}")

        with LOCK:
            STATE["message"] = "Removing the previous demo cluster..."
        stop_cluster(mlaunch)
        process_count = 1
        if config["topology"] == "replica":
            process_count = config["nodes"] + config["arbiters"]
        elif config["topology"] == "sharded":
            process_count = config["shards"] + config["configs"] + config["mongos"]
        ports = available_port_range(process_count)
        with LOCK:
            STATE["ports"] = list(ports)
        shutil.rmtree(DATA_DIR, ignore_errors=True)
        DATA_DIR.parent.mkdir(parents=True, exist_ok=True)

        command = [str(mlaunch), "--dir", str(DATA_DIR), "--binarypath", str(binary_path), "--port", str(ports.start)]
        if config["topology"] == "single":
            command.append("--single")
        elif config["topology"] == "replica":
            command += ["--replicaset", "--nodes", str(config["nodes"])]
            if config["arbiters"]:
                command.append("--arbiter")
        else:
            command += ["--replicaset", "--sharded", str(config["shards"]), "--config", str(config["configs"]), "--mongos", str(config["mongos"])]
        with LOCK:
            STATE["message"] = "Starting MongoDB processes..."
        run(command)
        connection = f"mongodb://127.0.0.1:{ports.start}/demo"
        if config["topology"] == "replica":
            with LOCK:
                STATE["message"] = "Waiting for a replica set primary..."
            wait_for_primary(ports.start)
            connection += "?replicaSet=replset"
        load_sample_data(config["sample_mb"], connection)
        with LOCK:
            STATE.update(status="ready", message="Cluster is ready.", connection=connection)
        add_log(f"Cluster is ready. Connect with: mongosh {connection}")
    except Exception as error:
        add_log(f"ERROR: {error}")
        with LOCK:
            STATE.update(status="error", message=str(error), connection="")


class App(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(ROOT), **kwargs)

    def log_message(self, format: str, *args) -> None:
        return

    def end_headers(self) -> None:
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def send_json(self, data: dict, status: HTTPStatus = HTTPStatus.OK) -> None:
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if urlparse(self.path).path == "/api/status":
            with LOCK:
                data = STATE.copy()
            data["nodes"] = cluster_nodes(data["topology"], data["ports"])
            # Tells the page this server honours the visualizer's run mode. A server from an earlier
            # version ignores the mode and would run a "simulated" command on the cluster.
            data["runModes"] = True
            self.send_json(data)
            return
        if urlparse(self.path).path == "/api/collections":
            self.send_json(list_collections())
            return
        if urlparse(self.path).path == "/":
            self.path = "/index.html"
        super().do_GET()

    def do_POST(self) -> None:
        route = urlparse(self.path).path
        if route not in {"/api/create", "/api/add-data", "/api/indexes", "/api/mock-data", "/api/stop", "/api/shell", "/api/visualize"}:
            self.send_error(HTTPStatus.NOT_FOUND)
            return
        if route == "/api/visualize":
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 <= size <= MAX_BODY_BYTES:
                    raise ValueError("The command is too large.")
                payload = json.loads(self.rfile.read(size))
                query = str(payload.get("query", "")).strip() if isinstance(payload, dict) else ""
                if not query:
                    raise ValueError("Enter a query to visualize.")
                mode = payload.get("mode") or ""
                if mode not in {"", "live", "simulation"}:
                    raise ValueError("Choose Live cluster or Simulation.")
                self.send_json(visualize(query, mode))
            except (ValueError, RuntimeError, RecursionError) as error:
                self.send_json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
            return
        if not OPERATION_LOCK.acquire(blocking=False):
            self.send_json({"error": "Another cluster operation is in progress."}, HTTPStatus.CONFLICT)
            return
        if route == "/api/mock-data":
            with LOCK:
                live = bool(STATE["connection"])
            if not live:
                OPERATION_LOCK.release()
                self.send_json({"error": "Create a cluster in Cluster lab first; mock data is loaded into the running cluster."}, HTTPStatus.BAD_REQUEST)
                return
            # Marked as working before answering, so the page never mistakes the previous status for this load's outcome.
            with LOCK:
                STATE.update(status="working", message="Loading mock data...")
            threading.Thread(target=self.run_operation, args=(load_mock_data,), daemon=True).start()
            self.send_json({"message": "Mock data load started."}, HTTPStatus.ACCEPTED)
            return
        if route in {"/api/create", "/api/add-data", "/api/indexes", "/api/shell"}:
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 <= size <= MAX_BODY_BYTES:
                    raise ValueError("Request body is too large.")
                payload = json.loads(self.rfile.read(size))
                if not isinstance(payload, dict):
                    raise ValueError("Request body must be an object.")
            except (ValueError, RecursionError):
                OPERATION_LOCK.release()
                self.send_json({"error": "Invalid request body."}, HTTPStatus.BAD_REQUEST)
                return
            if route == "/api/create":
                threading.Thread(target=self.run_operation, args=(create_cluster, payload), daemon=True).start()
                self.send_json({"message": "Cluster creation started."}, HTTPStatus.ACCEPTED)
            elif route in {"/api/add-data", "/api/indexes"}:
                if route == "/api/add-data":
                    validator, operation, started = additional_data_config, add_collection_data, "Additional data load started."
                else:
                    validator, operation, started = index_config, create_indexes, "Index creation started."
                # Validate before answering so a bad upload is reported in the form, not only in the log.
                try:
                    config = validator(payload)
                except ValueError as error:
                    OPERATION_LOCK.release()
                    self.send_json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
                    return
                threading.Thread(target=self.run_operation, args=(operation, config), daemon=True).start()
                self.send_json({"message": started}, HTTPStatus.ACCEPTED)
            else:
                try:
                    output = execute_shell(str(payload.get("command", "")))
                    self.send_json({"output": output})
                except (RuntimeError, ValueError) as error:
                    self.send_json({"error": str(error)}, HTTPStatus.BAD_REQUEST)
                finally:
                    OPERATION_LOCK.release()
            return
        threading.Thread(target=self.run_operation, args=(self.stop,), daemon=True).start()
        self.send_json({"message": "Stopping cluster."}, HTTPStatus.ACCEPTED)

    @staticmethod
    def run_operation(operation, *args) -> None:
        try:
            operation(*args)
        finally:
            OPERATION_LOCK.release()

    def stop(self) -> None:
        try:
            with LOCK:
                STATE.update(status="working", message="Stopping demo cluster...")
            mlaunch = VENV_DIR / "bin" / "mlaunch"
            stop_cluster(mlaunch if mlaunch.exists() else None)
            with LOCK:
                STATE.update(status="idle", message="Cluster stopped.", connection="", topology="", ports=[])
        except Exception as error:
            add_log(f"ERROR: {error}")
            with LOCK:
                STATE.update(status="error", message=str(error))


def web_server(preferred: int) -> ThreadingHTTPServer:
    """Bind the site to `preferred`, or to the next free local port when that one is taken."""
    for port in range(preferred, 65536):
        # The server sets SO_REUSEADDR, which on macOS lets bind() succeed next to another
        # application listening on every interface, so look for a listener first.
        if not ports_available(port, 1):
            continue
        try:
            return ThreadingHTTPServer(("127.0.0.1", port), App)
        except OSError as error:
            if error.errno != errno.EADDRINUSE:
                raise
    raise RuntimeError(f"No local port from {preferred} upward is available for the site.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=WEB_PORT, help=f"preferred port (default {WEB_PORT}); the next free port is used when it is taken")
    parser.add_argument("--open", action="store_true", help="open the site in the default browser once the server is listening")
    arguments = parser.parse_args()
    if not 1 <= arguments.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    server = web_server(arguments.port)
    port = server.server_address[1]
    if port != arguments.port:
        print(f"Port {arguments.port} is in use; using port {port} instead.")
    url = f"http://127.0.0.1:{port}"
    print(f"Demo Cluster Site: {url}", flush=True)
    reattach_cluster()
    if STATE["connection"]:
        print(f"Reconnected to the running demo cluster: {STATE['connection']}", flush=True)
    if arguments.open:
        webbrowser.open(f"{url}/?refresh={int(time.time())}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
