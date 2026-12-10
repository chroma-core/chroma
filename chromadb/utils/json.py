"""JSON serialization backed by meteorjson, with a stdlib fallback.

meteorjson is a maintained fork of orjson with the same API; it ships
wheels for Python 3.10+, so on Python 3.9 this falls back to the
standard library. All call sites in this package go through here so
the fallback only exists in one place.
"""

from typing import Any, Callable, Optional

try:
    import meteorjson as _backend

    OPT_SERIALIZE_NUMPY = _backend.OPT_SERIALIZE_NUMPY
    OPT_APPEND_NEWLINE = _backend.OPT_APPEND_NEWLINE
    dumps = _backend.dumps
    loads = _backend.loads
except ImportError:
    import datetime
    import json as _stdlib_json
    import uuid

    import numpy as np

    # Flags mirror the option bits callers pass to dumps. The fallback
    # always serializes numpy values, so OPT_SERIALIZE_NUMPY is a no-op.
    OPT_SERIALIZE_NUMPY = 0
    OPT_APPEND_NEWLINE = 1

    def _default(obj: Any) -> Any:
        if isinstance(obj, np.ndarray):
            return obj.tolist()
        if isinstance(obj, np.integer):
            return int(obj)
        if isinstance(obj, np.floating):
            return float(obj)
        if isinstance(obj, np.bool_):
            return bool(obj)
        if isinstance(obj, (datetime.datetime, datetime.date, datetime.time)):
            return obj.isoformat()
        if isinstance(obj, uuid.UUID):
            return str(obj)
        raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")

    def dumps(
        obj: Any,
        *,
        default: Optional[Callable[[Any], Any]] = None,
        option: Optional[int] = None,
    ) -> bytes:
        def _handler(value: Any) -> Any:
            try:
                return _default(value)
            except TypeError:
                if default is not None:
                    return default(value)
                raise

        raw = _stdlib_json.dumps(obj, default=_handler, separators=(",", ":")).encode(
            "utf-8"
        )
        if option is not None and option & OPT_APPEND_NEWLINE:
            raw += b"\n"
        return raw

    def loads(data: Any) -> Any:
        return _stdlib_json.loads(data)
