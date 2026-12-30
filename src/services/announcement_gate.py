"""Shared scan and intraday gate without network or analysis dependencies."""
from collections.abc import Mapping


def hk_announcement_lookup_failed(code, evidence):
    """News coverage cannot repair an explicitly failed official lookup."""
    if not str(code).strip().upper().startswith("HK") or not isinstance(evidence, Mapping):
        return False
    block = evidence.get("announcements")
    return isinstance(block, Mapping) and (
        block.get("coverage_reason") in ("lookup_failed", "index_rejected")
        or block.get("status") in ("unavailable", "invalid_payload", "failed", "timeout")
    )
