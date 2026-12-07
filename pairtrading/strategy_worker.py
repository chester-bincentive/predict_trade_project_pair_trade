from __future__ import annotations

import json
import math
import sys
from typing import Any

from .strategy_signal import decide


PROTOCOL_VERSION = 1


def main() -> int:
    """Persistent JSONL strategy worker; stdout is reserved for protocol replies."""
    for raw in sys.stdin:
        request_id: Any = None
        try:
            request = json.loads(raw)
            if not isinstance(request, dict):
                raise ValueError("request_must_be_object")
            request_id = request.get("id")
            if request.get("version", PROTOCOL_VERSION) != PROTOCOL_VERSION:
                raise ValueError("unsupported_protocol_version")
            features = request.get("features")
            if not isinstance(features, dict):
                raise ValueError("features_must_be_object")
            response: dict[str, Any] = {
                "version": PROTOCOL_VERSION,
                "id": request_id,
                "ok": True,
                "decision": decide(features),
            }
        except (json.JSONDecodeError, ValueError, TypeError) as exc:
            response = {
                "version": PROTOCOL_VERSION,
                "id": request_id,
                "ok": False,
                "error": str(exc) or type(exc).__name__,
            }
            print("strategy worker rejected malformed feature request", file=sys.stderr, flush=True)
        except Exception as exc:
            response = {
                "version": PROTOCOL_VERSION,
                "id": request_id,
                "ok": False,
                "error": "internal_error",
            }
            print(f"strategy worker internal error ({type(exc).__name__})", file=sys.stderr, flush=True)
        sys.stdout.write(json.dumps(response, separators=(",", ":"), allow_nan=False) + "\n")
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
