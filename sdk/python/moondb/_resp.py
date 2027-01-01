"""One reply shape for the parsers, whichever protocol the connection speaks."""

from __future__ import annotations

from typing import Any


def _name(val: Any) -> str:  # noqa: ANN401 -- RESP boundary
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return str(val)


def _flat_pairs(pairs: dict[Any, Any]) -> list[Any]:
    return [item for pair in pairs.items() for item in pair]


def flat_info(raw: Any) -> Any:  # noqa: ANN401 -- RESP boundary
    """``FT.INFO`` as the alternating list RESP2 sends."""
    return _flat_pairs(raw) if isinstance(raw, dict) else raw


def flat_search(raw: Any) -> Any:  # noqa: ANN401 -- RESP boundary
    """``FT.SEARCH`` as the list RESP2 sends.

    redis-py 8 speaks RESP3 unless told otherwise, and there the reply is a map
    of ``total_results`` and ``results``. Anything else passes through.
    """
    if not isinstance(raw, dict):
        return raw
    reply = {_name(k): v for k, v in raw.items()}
    out: list[Any] = [reply.pop("total_results", 0)]
    for doc in reply.pop("results", None) or []:
        if not isinstance(doc, dict):
            continue
        doc = {_name(k): v for k, v in doc.items()}
        fields = doc.get("extra_attributes")
        out += [doc.get("id", b""), _flat_pairs(fields) if isinstance(fields, dict) else []]
    for key in ("attributes", "format", "warning"):
        reply.pop(key, None)
    # What is left is a hybrid search's counts per stream.
    return out + _flat_pairs(reply)
