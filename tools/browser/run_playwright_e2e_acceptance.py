"""Run Chromium against one Phase 5 target and verify its downloaded artifact."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(1, str(PROJECT_ROOT / "tools"))


def verify_zip(path, source_sha256):
    from aios.tool.engineering import verify_delivery_zip_bytes_python

    return verify_delivery_zip_bytes_python(path.read_bytes(), source_sha256, multi_file=True)


def public_retest(downloaded, files, deadline):
    from aios.tool.engineering import manifest

    fixture = manifest("order_service", include_reference=False)
    if set(files) != set(fixture["editable_files"]):
        raise ValueError("unexpected source file set in downloaded ZIP")
    tests = fixture["public_tests"]
    with TemporaryDirectory(prefix="aios-phase5-retest-") as tmp_dir:
        root = Path(tmp_dir)
        for rel, source in files.items():
            dest = root / "src" / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(source.encode("utf-8"))
        with ZipFile(downloaded) as archive:
            for rel, source in tests.items():
                raw = archive.read(rel)
                if raw != source.encode("utf-8"):
                    raise ValueError("downloaded public tests differ from the frozen project fixture")
                dest = root / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(raw)
        check = subprocess.run(
            [sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests", "-v"],
            cwd=root,
            env={**os.environ, "PYTHONPATH": "src"},
            capture_output=True,
            encoding="utf-8",
            timeout=deadline,
        )
        return check.returncode, (check.stdout + check.stderr).replace(str(root), "<ZIP-workspace>")


def alter_zip(src, dest):
    with ZipFile(src) as original, ZipFile(dest, "w") as changed:
        target = "src/pricing.py"
        for name in original.namelist():
            raw = original.read(name)
            changed.writestr(name, raw + b"\n# Phase 5 tamper control\n" if name == target else raw)


def write_summary(report, out_dir, legacy):
    (out_dir / "playwright_e2e_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )
    lines = [
        "# AIOS 控制台浏览器验收", "",
        f"- 目标：`{report['target']}`",
        f"- 结果：**{report['passed_cases']}/6**",
        f"- 页面异常 / 控制台错误：{report['page_error_count']} / {report['console_error_count']}",
        f"- 回环模型夹具实际调用次数：{report['fixture_calls']}",
        f"- 验收退出码：{report['exit_code']}", "",
        "| 用例 | 结果 | 截图 |", "|---|---|---|",
    ]
    for case in report["cases"]:
        screenshot = case.get("screenshot")
        lines.append(f"| {case['title']} | {'PASS' if case['passed'] else 'FAIL'} | {screenshot or ''} |")
    delivery = next((case for case in report["cases"] if "downloaded_zip_sha256" in case), None)
    if delivery:
        lines.extend([
            "", "## 下载证据", "",
            f"- 浏览器 ZIP SHA-256：`{delivery['downloaded_zip_sha256']}`",
            f"- 后端 ZIP SHA-256：`{delivery['expected_zip_sha256']}`",
            f"- 源码树 SHA-256：`{delivery['verified_source_sha256']}`",
            f"- 解包独立测试退出码：{delivery.get('independent_public_retest_exit_code', '未执行')}",
            f"- 篡改副本校验退出码：{delivery.get('tampered_zip_verifier_exit_code', '未执行')}",
        ])
    if report.get("error"):
        lines.extend(("", f"验收错误：{report['error']}"))
    evidence = "\n".join(lines) + "\n"
    (out_dir / "playwright_e2e_report.md").write_text(evidence, encoding="utf-8")
    if legacy:
        legacy_report = PROJECT_ROOT / "docs" / "Playwright_核心链路浏览器自动验收报告.md"
        legacy_report.parent.mkdir(parents=True, exist_ok=True)
        legacy_report.write_text(evidence, encoding="utf-8")


def parse_arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    # The offline verifier can still run in a copy without other target dependencies.
    from phase5_target import add_target_arguments

    add_target_arguments(parser)
    parser.add_argument("--verify-zip", type=Path, help="Verify a downloaded multi-file ZIP without launching a server")
    parser.add_argument("--expected-source-sha256", help="Expected source tree SHA-256 for --verify-zip")
    args = parser.parse_args()
    if args.verify_zip and not re.fullmatch(r"[0-9a-f]{64}", args.expected_source_sha256 or ""):
        parser.error("--verify-zip requires --expected-source-sha256 with a lowercase SHA-256")
    return args


def run_browser(node, target, out_dir):
    env = {
        **os.environ,
        "AIOS_BASE_URL": target.base_url,
        "AIOS_E2E_OUT_DIR": str(out_dir),
    }
    with (out_dir / "browser.stdout.log").open("w", encoding="utf-8") as stdout, (
        out_dir / "browser.stderr.log"
    ).open("w", encoding="utf-8") as stderr:
        browser = subprocess.run(
            [node, str(Path(__file__).with_name("playwright_e2e_runner.js"))],
            cwd=PROJECT_ROOT, env=env, stdout=stdout, stderr=stderr, timeout=120,
        )
        return browser.returncode


def verify_download(report, out_dir):
    case = next((case for case in report["cases"] if case["id"] == "case_01_multifile_order_service_e2e"), None)
    if case is None:
        raise ValueError("engineering browser case did not record a downloaded ZIP")
    identity = case["job_id"]
    if not re.fullmatch(r"[0-9a-fA-F]{32}", identity or ""):
        raise ValueError("invalid engineering job ID")
    zip_path = out_dir / f"case1_{identity[:10]}_delivery.zip"
    zipped = zip_path.read_bytes()
    zipped_sha256 = hashlib.sha256(zipped).hexdigest()
    if not zipped_sha256 == case["downloaded_zip_sha256"] == case["expected_zip_sha256"]:
        raise ValueError("downloaded ZIP SHA-256 differs from the browser or backend records")
    expected = case["verified_source_sha256"]
    read_back = verify_zip(zip_path, expected)
    case["zip_cryptographic_verification"] = {
        "verified": read_back["verified"],
        "source_tree_sha256": read_back["source_tree_sha256"],
        "files": sorted(read_back["files"]),
    }
    retest, log = public_retest(zip_path, read_back["files"], 15)
    (out_dir / "zip_public_retest.log").write_text(log, encoding="utf-8")
    case["independent_public_retest_exit_code"] = retest

    tamper = out_dir / f"case1_{identity[:10]}_tampered.zip"
    alter_zip(zip_path, tamper)
    control = subprocess.run(
        [sys.executable, "-B", __file__, "--verify-zip", str(tamper), "--expected-source-sha256", expected],
        capture_output=True, encoding="utf-8", timeout=15,
    )
    reason_logged = "Guardrail #5 mismatch" in control.stderr
    case["tampered_zip_verifier_exit_code"] = control.returncode
    case["tampered_zip_source_mismatch"] = reason_logged
    (out_dir / "zip_tamper_retest.log").write_text(control.stderr, encoding="utf-8")
    if retest != 0 or control.returncode != 1 or not reason_logged:
        raise ValueError("download independent test or negative ZIP control failed")


def main() -> int:
    args = parse_arguments()
    if args.verify_zip:
        os.environ["AIOS_BACKEND"] = "python"
        try:
            verify_zip(args.verify_zip, args.expected_source_sha256)
        except (BadZipFile, KeyError, OSError, ValueError) as exc:
            print(f"Downloaded ZIP verification failed: {exc}", file=sys.stderr)
            return 1
        return 0

    os.environ["AIOS_BACKEND"] = "rust" if args.target == "facade" else "python"
    from phase5_target import launch_target

    legacy = args.out is None and args.target == "python"
    default_name = "playwright_e2e" if legacy else f"playwright_e2e_{args.target}"
    out_dir = (args.out or PROJECT_ROOT / "reports" / default_name).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "playwright_e2e_report.json"
    report_path.unlink(missing_ok=True)
    report = {
        "target": args.target,
        "evidence_kind": "python-reference" if args.target == "python" else args.target,
        "fixture_kind": "offline-loopback-sse",
        "cases": [],
        "passed_cases": 0,
        "total_cases": 0,
        "page_error_count": None,
        "console_error_count": None,
        "fixture_calls": 0,
        "exit_code": 1,
    }
    try:
        node = shutil.which(os.environ.get("NODE_BIN") or "node")
        if not node:
            raise RuntimeError("Node.js executable was not found")
        with launch_target(args, out_dir) as target:
            from phase5_fixture import ModelFixture, configure_fixture, console_request

            with ModelFixture() as fixture:
                report["target_identity"] = target.identity
                status, body = console_request(target.base_url, "/api/chat/status")
                if status != 200:
                    raise RuntimeError(f"Initial chat status returned HTTP {status}")
                initial = json.loads(body)
                unconfigured_status, _ = console_request(
                    target.base_url, "/api/jobs",
                    {"preset": "engineering", "project": "order_service", "prompt": "Phase 5 unconfigured guard"},
                    initial["csrf"],
                )
                report["unconfigured_engineering_http_status"] = unconfigured_status
                if unconfigured_status != 400 or fixture.calls != 0:
                    raise RuntimeError("unconfigured console accepted an engineering job or made a model call")
                configure_fixture(target.base_url, fixture)
                try:
                    report["browser_exit_code"] = run_browser(node, target, out_dir)
                    if report_path.exists():
                        report.update(json.loads(report_path.read_text(encoding="utf-8")))
                finally:
                    report["fixture_calls"] = fixture.calls
                    report["rejected_fixture_calls"] = fixture.rejected
                if report["cases"]:
                    verify_download(report, out_dir)
                if report["browser_exit_code"] != 0 or report["passed_cases"] != 6 or report["page_error_count"] != 0:
                    reason = report.get("browser_failure") or "did not pass six cases with zero page errors"
                    raise RuntimeError(f"browser acceptance failed: {reason}")
                if fixture.calls != 2 or fixture.rejected != 0:
                    raise RuntimeError("expected exactly two accepted engineering fixture calls and zero rejected requests")
        report["exit_code"] = 0
    except (BadZipFile, ImportError, KeyError, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        report["error"] = str(exc).replace(str(out_dir), "<evidence-dir>").replace(str(PROJECT_ROOT), "<project-dir>")
        print(f"Playwright acceptance failed: {report['error']}", file=sys.stderr)
    finally:
        write_summary(report, out_dir, legacy)
    if report["exit_code"] == 0:
        print(f"Playwright {args.target}: {report['passed_cases']}/6, ZIP verified")
    return report["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())
