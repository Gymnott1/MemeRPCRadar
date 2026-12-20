"""Append-only event store (SQLite): events, canary_readings, score_transitions."""

from .sqlite import Store, WriteResult, canonical_json, content_hash

__all__ = ["Store", "WriteResult", "canonical_json", "content_hash"]
