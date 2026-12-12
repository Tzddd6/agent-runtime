"""Independent verifier for this repository's deterministic order_service fixture only.

Run as an unprivileged user. No runtime imports or hidden tests from the archive.
Only the known response files can execute. This is not a general untrusted-code sandbox.
"""
import argparse
import ast
import hashlib
import io
import json
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[2]
TESTS = {
    "public": (3, "be7ec924f20d7e8368d1c696b488175477fddcea71571f2e5ef7781a8123770b"),
    "hidden": (2, "59af35282569347f4a83e76d8a1f1a845cb44f13d791b2bcee6c233a2d9d7e64"),
}
FILES = ["src/pricing.py", "src/refunds.py", "src/shipping.py"]
SUMS = "SHA256SUMS.txt"
TREE = "__SOURCE_TREE_SHA256__"
MEMBERS = set(FILES) | {"tests/test_public.py", "README.md", "patch.diff",
                        "test_verification_log.json", "execution_evidence.json", SUMS}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def fixture():
    # AST literal extraction avoids importing either candidate's runtime.
    tree = ast.parse((ROOT / "aios/tool/engineering.py").read_bytes())
    values = {s.target.id: ast.literal_eval(s.value) for s in tree.body
              if isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name)
              and s.target.id in {"ORDER_SERVICE_TESTS", "ORDER_SERVICE_REFERENCE_FIX"}}
    tests = values["ORDER_SERVICE_TESTS"]
    for kind, (_, expected) in TESTS.items():
        check(sha(tests[f"tests/test_{kind}.py"].encode()) == expected, "fixture test drift")
    return tests, values["ORDER_SERVICE_REFERENCE_FIX"]


TRUSTED, RESPONSE = fixture()


def unpack(raw, workflow_id=None):
    check(0 < len(raw) <= 8 << 20, "invalid ZIP length")
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        entries = z.infolist()
        check(len(entries) == len(MEMBERS) and {e.orig_filename for e in entries} == MEMBERS,
              "wrong ZIP members")
        check(all(stat.S_IFMT(e.external_attr >> 16) in (0, stat.S_IFREG) for e in entries),
              "unsupported entry type")
        check(sum(e.file_size for e in entries) <= 8 << 20, "oversize ZIP")
        contents = {name: z.read(name) for name in MEMBERS}
    sums = {}
    for line in contents[SUMS].decode().splitlines():
        digest, name = line.split("  ", 1)
        check(name not in sums, "duplicate digest")
        sums[name] = digest
    check(set(sums) == MEMBERS - {SUMS} | {TREE}, "wrong checksum members")
    for name in MEMBERS - {SUMS}:
        check(sha(contents[name]) == sums[name], f"checksum mismatch {name}")
    check(contents["tests/test_public.py"] == TRUSTED["tests/test_public.py"].encode(),
          "public test tampering")
    tree = hashlib.sha256()
    for name in FILES:
        data = contents[name]
        bare = name.removeprefix("src/")
        tree.update(f"{bare}:{len(data)}\n".encode() + data + b"\n")
        check(data == RESPONSE[bare].encode(), "unexpected offline provider response")
    digest = tree.hexdigest()
    report = json.loads(contents["test_verification_log.json"])
    evidence = json.loads(contents["execution_evidence.json"])
    check(sums[TREE] == digest == report["verified_source_sha256"]
          == evidence["candidate_sha256"] == evidence["verified_source_sha256"],
          "source tree mismatch")
    check(report["workflow_id"] == evidence["workflow_id"]
          and (workflow_id is None or report["workflow_id"] == workflow_id),
          "wrong workflow")
    check(report["project"] == evidence["project"] == "order_service"
          and report["tests_intact"] is True and evidence["schema_version"] == 1,
          "invalid verification evidence")
    return contents, digest


def judge(raw, workflow_id=None):
    contents, digest = unpack(raw, workflow_id)
    result = {"source_sha256": digest}
    for kind, (count, _) in TESTS.items():
        # Separate directories and fresh interpreters prevent state leaking between suites.
        with tempfile.TemporaryDirectory(prefix="nn-order-") as tmp:
            for name in FILES:
                (Path(tmp) / Path(name).name).write_bytes(contents[name])
            (Path(tmp) / "suite.py").write_text(TRUSTED[f"tests/test_{kind}.py"])
            proc = subprocess.run(
                [sys.executable, "-I", "-S", "-B", "-c",
                 "import sys, unittest; sys.path.insert(0,'.'); unittest.main(module='suite',verbosity=2)"],
                cwd=tmp, capture_output=True, timeout=10, text=True,
                env={"LANG": "C.UTF-8", "PATH": "/usr/bin:/bin"})
            log = proc.stderr.strip()
            ok = (proc.returncode == 0 and f"Ran {count} tests in " in log
                  and log.endswith("\nOK") and log.count(" ... ok\n") == count)
            result[kind] = {"passed": count if ok else 0, "log": log}
    result["passed"] = all(result[k]["passed"] == n for k, (n, _) in TESTS.items())
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("zip", type=Path)
    parser.add_argument("--workflow-id")
    args = parser.parse_args()
    verdict = judge(args.zip.read_bytes(), args.workflow_id)
    print(json.dumps(verdict, indent=2))
    sys.exit(0 if verdict["passed"] else 1)
