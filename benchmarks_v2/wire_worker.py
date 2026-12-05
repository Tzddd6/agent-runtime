"""Portable reference process for the B1 text.stats workload."""

import json
import sys


def text_stats(text):
    return {"chars": len(text), "words": len(text.split()), "lines": len(text.splitlines())}


def main():
    for line in sys.stdin:
        request = json.loads(line)
        match request:
            case {"op": "ping"}:
                reply = {"ok": True}
            case {"op": "exec", "operation": "text.stats", "params": {"text": text}}:
                reply = {"ok": True, "result": text_stats(text)}
            case {"op": "shutdown"}:
                print(json.dumps({"ok": True, "bye": True}), flush=True)
                return
            case _:
                raise ValueError("Unsupported benchmark worker request")
        print(json.dumps(reply), flush=True)


if __name__ == "__main__":
    main()
