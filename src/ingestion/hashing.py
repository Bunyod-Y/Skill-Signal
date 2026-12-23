"""Deterministic payload hashing: canonical JSON -> sha256.

Canonical form: recursively sorted keys, no insignificant whitespace,
UTF-8. Two payloads with identical business content hash identically
regardless of source key order.
"""
import hashlib
import json


def canonical_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def payload_hash(obj) -> str:
    return hashlib.sha256(canonical_json(obj).encode("utf-8")).hexdigest()
