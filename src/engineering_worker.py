"""Run fixed test vectors against an AST-validated controlled Python candidate."""
import json
import io
import os
import resource
import sys
import unittest

resource.setrlimit(resource.RLIMIT_CPU, (3, 4))
resource.setrlimit(resource.RLIMIT_AS, (128 * 1024 * 1024, 128 * 1024 * 1024))
resource.setrlimit(resource.RLIMIT_FSIZE, (1024 * 1024, 1024 * 1024))
resource.setrlimit(resource.RLIMIT_NOFILE, (32, 32))
payload = json.load(sys.stdin)
if payload.get("mode") == "unittest":
    workspace = payload["workspace"]
    sys.path.insert(0, workspace)
    os.chdir(workspace)
    loader = unittest.TestLoader()
    tests = loader.discover(start_dir=os.path.join(workspace, "tests"), pattern=payload["test"])
    if "shard" in payload:
        def cases(suite):
            for case in suite:
                if isinstance(case, unittest.TestSuite):
                    yield from cases(case)
                else:
                    yield case

        ordered = sorted(cases(tests), key=lambda test: test.id())
        tests = unittest.TestSuite(ordered[payload["shard"]::2])
    output = io.StringIO()
    result = unittest.TextTestRunner(stream=output, verbosity=2).run(tests)
    metrics = {"tests_run": result.testsRun, "skipped": len(result.skipped),
               "failures": len(result.failures), "errors": len(result.errors),
               "failure_details": [f"{test}: {message}" for test, message in result.failures + result.errors]}
    count, skipped, failures, errors = (metrics[key] for key in ("tests_run", "skipped", "failures", "errors"))
    success = count > 0 and skipped < count and failures == 0 and errors == 0
    log = (output.getvalue() + "\n__UNITTEST_JSON__:" + json.dumps(metrics)).strip()[:4000]
    print(json.dumps({"total": count, "tests_run": count, "passed": max(0, count - skipped - failures - errors),
                      "skipped": skipped, "failed": failures, "failures": failures, "errors": errors,
                      "timed_out": False, "exit_code": 0, "success": success, "log": log,
                      "details": metrics["failure_details"]}, ensure_ascii=False))
    sys.exit(0)

namespace = {"__builtins__": {"ValueError": ValueError, "min": min, "max": max, "len": len}}
exec(compile(payload["source"], "<candidate>", "exec"), namespace)


def suite(cases):
    details = []
    for name, args, expected in cases:
        try:
            actual = namespace[name](*args)
            ok = actual == expected
        except Exception as exc:
            actual = f"Error: {exc}"
            ok = False
        details.append({"function": name, "args": args, "expected": expected, "actual": actual, "ok": ok})
    passed = sum(item["ok"] for item in details)
    failed = len(details) - passed
    return {"total": len(details), "passed": passed, "failed": failed, "errors": 0,
            "success": failed == 0, "details": details}


public = suite(payload["public"])
heldout = suite(payload["heldout"])
print(json.dumps({"public": public, "heldout": heldout,
                  "success": public["success"] and heldout["success"],
                  "failing_count": public["failed"] + heldout["failed"]}, ensure_ascii=False))
