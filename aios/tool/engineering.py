"""
Controlled Python Engineering Repair Projects for AIOS Kernel (pricing, intervals, text_normalization, order_service).
Includes AST subset checker, multi-file order_service project with cross-file defects, 6 anti-fake-fix guardrails,
isolated disk workspace unittest execution, and deterministic deliverable bundle packaging.
"""
from __future__ import annotations

import ast
import hashlib
import io
import json
import os
import selectors
import signal
import subprocess
import sys
import time
import unittest
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path
    from typing import Any, Dict, List, Optional, Tuple

from aios.backend import native_extension


ORDER_SERVICE_FILES: Dict[str, str] = {
    "pricing.py": (
        "def line_subtotal_cents(unit_cents, quantity, tier_discount_pct, coupon_cents):\n"
        "    if unit_cents < 0 or quantity <= 0 or tier_discount_pct < 0 or tier_discount_pct > 100 or coupon_cents < 0:\n"
        '        raise ValueError("invalid pricing input")\n'
        "    gross = unit_cents * quantity\n"
        "    # Bug 1: applies coupon before percentage tier discount and allows negative subtotal\n"
        "    discounted = ((gross - coupon_cents) * (100 - tier_discount_pct)) // 100\n"
        "    return discounted\n"
    ),
    "shipping.py": (
        "from pricing import line_subtotal_cents\n\n"
        "def calculate_shipping_cents(subtotal_cents, weight_grams, is_remote):\n"
        "    if subtotal_cents < 0 or weight_grams <= 0:\n"
        '        raise ValueError("invalid shipping input")\n'
        "    # Bug 2: uses strict > 5000 instead of >= 5000 and waives remote surcharge on free base shipping\n"
        "    if subtotal_cents > 5000:\n"
        "        return 0\n"
        "    extra_kg = max(0, (weight_grams - 1000 + 999) // 1000)\n"
        "    base = 500 + extra_kg * 200\n"
        "    return base + (300 if is_remote else 0)\n"
    ),
    "refunds.py": (
        "from pricing import line_subtotal_cents\n"
        "from shipping import calculate_shipping_cents\n\n"
        "def compute_refund_cents(unit_cents, total_qty, returned_qty, tier_discount_pct, coupon_cents, weight_grams, is_remote, shipped, already_refunded_cents):\n"
        "    if returned_qty <= 0 or returned_qty > total_qty or already_refunded_cents < 0:\n"
        '        raise ValueError("invalid refund input")\n'
        "    subtotal = line_subtotal_cents(unit_cents, total_qty, tier_discount_pct, coupon_cents)\n"
        "    shipping = calculate_shipping_cents(subtotal, weight_grams, is_remote)\n"
        "    # Bug 3: integer division before multiplication loses cents, ignores unshipped full-return shipping refund, and lacks cap against remaining refundable amount\n"
        "    item_refund = (subtotal // total_qty) * returned_qty\n"
        "    shipping_refund = 0\n"
        "    return item_refund + shipping_refund\n"
    ),
}

ORDER_SERVICE_REFERENCE_FIX: Dict[str, str] = {
    "pricing.py": (
        "def line_subtotal_cents(unit_cents, quantity, tier_discount_pct, coupon_cents):\n"
        "    if unit_cents < 0 or quantity <= 0 or tier_discount_pct < 0 or tier_discount_pct > 100 or coupon_cents < 0:\n"
        '        raise ValueError("invalid pricing input")\n'
        "    gross = unit_cents * quantity\n"
        "    after_tier = (gross * (100 - tier_discount_pct)) // 100\n"
        "    return max(0, after_tier - coupon_cents)\n"
    ),
    "shipping.py": (
        "from pricing import line_subtotal_cents\n\n"
        "def calculate_shipping_cents(subtotal_cents, weight_grams, is_remote):\n"
        "    if subtotal_cents < 0 or weight_grams <= 0:\n"
        '        raise ValueError("invalid shipping input")\n'
        "    remote_fee = 300 if is_remote else 0\n"
        "    if subtotal_cents >= 5000:\n"
        "        return remote_fee\n"
        "    extra_kg = max(0, (weight_grams - 1000 + 999) // 1000)\n"
        "    base = 500 + extra_kg * 200\n"
        "    return base + remote_fee\n"
    ),
    "refunds.py": (
        "from pricing import line_subtotal_cents\n"
        "from shipping import calculate_shipping_cents\n\n"
        "def compute_refund_cents(unit_cents, total_qty, returned_qty, tier_discount_pct, coupon_cents, weight_grams, is_remote, shipped, already_refunded_cents):\n"
        "    if returned_qty <= 0 or returned_qty > total_qty or already_refunded_cents < 0:\n"
        '        raise ValueError("invalid refund input")\n'
        "    subtotal = line_subtotal_cents(unit_cents, total_qty, tier_discount_pct, coupon_cents)\n"
        "    shipping = calculate_shipping_cents(subtotal, weight_grams, is_remote)\n"
        "    total_paid = subtotal + shipping\n"
        "    if already_refunded_cents > total_paid:\n"
        '        raise ValueError("invalid refund input")\n'
        "    item_refund = (subtotal * returned_qty) // total_qty\n"
        "    shipping_refund = shipping if (not shipped and returned_qty == total_qty) else 0\n"
        "    raw_refund = item_refund + shipping_refund\n"
        "    remaining = max(0, total_paid - already_refunded_cents)\n"
        "    return min(raw_refund, remaining)\n"
    ),
}

ORDER_SERVICE_TESTS: Dict[str, str] = {
    "tests/test_public.py": (
        "import unittest\n"
        "from pricing import line_subtotal_cents\n"
        "from shipping import calculate_shipping_cents\n"
        "from refunds import compute_refund_cents\n\n"
        "class TestOrderServicePublic(unittest.TestCase):\n"
        "    def test_tier_discount_before_coupon_and_free_shipping_threshold(self):\n"
        "        # 3000 * 2 = 6000 -> 10% tier discount = 5400 -> minus 400 coupon = 5000\n"
        "        sub = line_subtotal_cents(3000, 2, 10, 400)\n"
        "        self.assertEqual(sub, 5000)\n"
        "        # Exactly 5000 qualifies for free base shipping, non-remote = 0\n"
        "        self.assertEqual(calculate_shipping_cents(sub, 1500, False), 0)\n\n"
        "    def test_remote_surcharge_and_unshipped_full_refund(self):\n"
        "        sub = line_subtotal_cents(3000, 2, 10, 400)\n"
        "        # Remote surcharge (300) still applies even when subtotal >= 5000\n"
        "        ship = calculate_shipping_cents(sub, 1500, True)\n"
        "        self.assertEqual(ship, 300)\n"
        "        # Full return before shipment refunds both subtotal (5000) and shipping (300)\n"
        "        ref = compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, False, 0)\n"
        "        self.assertEqual(ref, 5300)\n\n"
        "    def test_partial_refund_proration_and_idempotent_cap(self):\n"
        "        # 100 * 3 = 300, no discount/coupon -> 1 returned = 100\n"
        "        self.assertEqual(compute_refund_cents(100, 3, 1, 0, 0, 500, False, True, 0), 100)\n"
        "        # 100 * 1 = 100 -> 10% off = 90 -> 3 items = 270; 100*3 with 33% off = 201; 2 returned = (201*2)//3 = 134\n"
        "        self.assertEqual(compute_refund_cents(100, 3, 2, 33, 0, 500, False, True, 0), 134)\n\n"
        "if __name__ == '__main__':\n"
        "    unittest.main()\n"
    ),
    "tests/test_hidden.py": (
        "import unittest\n"
        "from pricing import line_subtotal_cents\n"
        "from shipping import calculate_shipping_cents\n"
        "from refunds import compute_refund_cents\n\n"
        "class TestOrderServiceHidden(unittest.TestCase):\n"
        "    def test_coupon_exceeding_discounted_total_floors_at_zero(self):\n"
        "        self.assertEqual(line_subtotal_cents(500, 1, 20, 999), 0)\n"
        "        self.assertEqual(calculate_shipping_cents(0, 2500, False), 900)\n\n"
        "    def test_shipped_full_return_excludes_shipping_and_caps_remaining(self):\n"
        "        # Subtotal = 5000, remote shipping = 300, total_paid = 5300\n"
        "        # Shipped full return only refunds items (5000), not shipping\n"
        "        self.assertEqual(compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, True, 0), 5000)\n"
        "        # If 4800 was already refunded, remaining refundable is capped at 5300 - 4800 = 500\n"
        "        self.assertEqual(compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, True, 4800), 500)\n"
        "        with self.assertRaises(ValueError):\n"
        "            compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, True, 6000)\n\n"
        "if __name__ == '__main__':\n"
        "    unittest.main()\n"
    ),
}



PROJECTS: Dict[str, Dict[str, Any]] = {
    "pricing": {
        "name": "金额计算 · 折扣、免邮与退款",
        "file": "pricing.py",
        "signatures": {
            "line_total_cents": ("unit_cents", "quantity", "discount_pct"),
            "shipping_cents": ("subtotal_cents",),
            "refund_cents": ("paid_cents", "returned_qty", "total_qty"),
        },
        "source": (
            "def line_total_cents(unit_cents, quantity, discount_pct):\n"
            "    if unit_cents < 0 or quantity < 0 or discount_pct < 0 or discount_pct > 100:\n"
            '        raise ValueError("invalid")\n'
            "    return unit_cents * quantity - discount_pct\n\n"
            "def shipping_cents(subtotal_cents):\n"
            "    if subtotal_cents < 0:\n"
            '        raise ValueError("invalid")\n'
            "    if subtotal_cents > 5000:\n"
            "        return 0\n"
            "    return 599\n\n"
            "def refund_cents(paid_cents, returned_qty, total_qty):\n"
            "    if paid_cents < 0 or total_qty <= 0 or returned_qty < 0 or returned_qty > total_qty:\n"
            '        raise ValueError("invalid")\n'
            "    return paid_cents // total_qty * returned_qty\n"
        ),
        "reference_fix": (
            "def line_total_cents(unit_cents, quantity, discount_pct):\n"
            "    if unit_cents < 0 or quantity < 0 or discount_pct < 0 or discount_pct > 100:\n"
            '        raise ValueError("invalid")\n'
            "    return (unit_cents * quantity * (100 - discount_pct)) // 100\n\n"
            "def shipping_cents(subtotal_cents):\n"
            "    if subtotal_cents < 0:\n"
            '        raise ValueError("invalid")\n'
            "    if subtotal_cents >= 5000:\n"
            "        return 0\n"
            "    return 599\n\n"
            "def refund_cents(paid_cents, returned_qty, total_qty):\n"
            "    if paid_cents < 0 or total_qty <= 0 or returned_qty < 0 or returned_qty > total_qty:\n"
            '        raise ValueError("invalid")\n'
            "    return (paid_cents * returned_qty) // total_qty\n"
        ),
        "requirements": (
            "line_total_cents: apply percentage discount_pct (0..100) to whole line and floor once. "
            "shipping_cents: free shipping (0) for subtotal_cents >= 5000, else 599. "
            "refund_cents: prorate whole paid_cents * returned_qty // total_qty and floor once."
        ),
        "public": [
            ("line_total_cents", (199, 3, 10), 537),
            ("shipping_cents", (5000,), 0),
            ("refund_cents", (100, 1, 3), 33),
        ],
        "heldout": [
            ("line_total_cents", (250, 4, 25), 750),
            ("shipping_cents", (4999,), 599),
            ("refund_cents", (100, 2, 3), 66),
        ],
    },
    "intervals": {
        "name": "时间区间 · 相交、分桶与 TTL",
        "file": "intervals.py",
        "signatures": {
            "overlap_seconds": ("start_a", "end_a", "start_b", "end_b"),
            "bucket_floor": ("timestamp", "window"),
            "is_expired": ("issued_at", "ttl", "now"),
        },
        "source": (
            "def overlap_seconds(start_a, end_a, start_b, end_b):\n"
            "    if end_a < start_a or end_b < start_b:\n"
            '        raise ValueError("invalid")\n'
            "    return min(end_a, end_b) - max(start_a, start_b)\n\n"
            "def bucket_floor(timestamp, window):\n"
            "    if timestamp < 0 or window <= 0:\n"
            '        raise ValueError("invalid")\n'
            "    return timestamp // window\n\n"
            "def is_expired(issued_at, ttl, now):\n"
            "    if ttl < 0:\n"
            '        raise ValueError("invalid")\n'
            "    return now > issued_at + ttl\n"
        ),
        "reference_fix": (
            "def overlap_seconds(start_a, end_a, start_b, end_b):\n"
            "    if end_a < start_a or end_b < start_b:\n"
            '        raise ValueError("invalid")\n'
            "    return max(0, min(end_a, end_b) - max(start_a, start_b))\n\n"
            "def bucket_floor(timestamp, window):\n"
            "    if timestamp < 0 or window <= 0:\n"
            '        raise ValueError("invalid")\n'
            "    return (timestamp // window) * window\n\n"
            "def is_expired(issued_at, ttl, now):\n"
            "    if ttl < 0:\n"
            '        raise ValueError("invalid")\n'
            "    return now >= issued_at + ttl\n"
        ),
        "requirements": (
            "overlap_seconds: return non-negative overlap duration (0 when disjoint). "
            "bucket_floor: align timestamp down to multiple of window. "
            "is_expired: true when now >= issued_at + ttl."
        ),
        "public": [
            ("overlap_seconds", (0, 5, 10, 15), 0),
            ("bucket_floor", (125, 60), 120),
            ("is_expired", (100, 30, 130), True),
        ],
        "heldout": [
            ("overlap_seconds", (2, 10, 5, 8), 3),
            ("bucket_floor", (59, 60), 0),
            ("is_expired", (100, 30, 129), False),
        ],
    },
    "text_normalization": {
        "name": "文本规范化 · 空白、词数与前缀",
        "file": "text_normalization.py",
        "signatures": {
            "normalize_spaces": ("text",),
            "word_count": ("text",),
            "has_prefix_ci": ("text", "prefix"),
        },
        "source": (
            "def normalize_spaces(text):\n"
            "    return text.strip()\n\n"
            "def word_count(text):\n"
            '    return len(text.split(" "))\n\n'
            "def has_prefix_ci(text, prefix):\n"
            "    return text.lower().startswith(prefix.lower())\n"
        ),
        "reference_fix": (
            "def normalize_spaces(text):\n"
            '    return " ".join(text.strip().split())\n\n'
            "def word_count(text):\n"
            "    return len(text.strip().split())\n\n"
            "def has_prefix_ci(text, prefix):\n"
            "    return text.strip().lower().startswith(prefix.strip().lower())\n"
        ),
        "requirements": (
            "normalize_spaces: collapse consecutive whitespace to single spaces and strip ends. "
            "word_count: return count of whitespace-delimited words (0 for blank string). "
            "has_prefix_ci: case-insensitive prefix match after stripping leading/trailing whitespace from both text and prefix."
        ),
        "public": [
            ("normalize_spaces", ("  hello   world  ",), "hello world"),
            ("word_count", ("   ",), 0),
            ("has_prefix_ci", ("  AIOS Kernel", "aios"), True),
        ],
        "heldout": [
            ("normalize_spaces", ("a\t\tb\nc",), "a b c"),
            ("word_count", ("one   two  three",), 3),
            ("has_prefix_ci", ("  openEuler", "  OPEN"), True),
        ],
    },
    "order_service": {
        "name": "多文件订单服务 · 计价、运费与按比例幂等退款",
        "file": "order_service/",
        "multi_file": True,
        "editable_files": ("pricing.py", "shipping.py", "refunds.py"),
        "allowed_imports": {
            "pricing.py": set(),
            "shipping.py": {"pricing"},
            "refunds.py": {"pricing", "shipping"},
        },
        "signatures": {
            "pricing.py": {
                "line_subtotal_cents": ("unit_cents", "quantity", "tier_discount_pct", "coupon_cents"),
            },
            "shipping.py": {
                "calculate_shipping_cents": ("subtotal_cents", "weight_grams", "is_remote"),
            },
            "refunds.py": {
                "compute_refund_cents": (
                    "unit_cents",
                    "total_qty",
                    "returned_qty",
                    "tier_discount_pct",
                    "coupon_cents",
                    "weight_grams",
                    "is_remote",
                    "shipped",
                    "already_refunded_cents",
                ),
            },
        },
        "files": ORDER_SERVICE_FILES,
        "tests": ORDER_SERVICE_TESTS,
        "source": json.dumps(ORDER_SERVICE_FILES, ensure_ascii=False, indent=2),
        "reference_fix": json.dumps(ORDER_SERVICE_REFERENCE_FIX, ensure_ascii=False, indent=2),
        "reference_fix_files": ORDER_SERVICE_REFERENCE_FIX,
        "requirements": (
            "1. pricing.py (`line_subtotal_cents`): 先对总额 `unit_cents * quantity` 应用百分比阶梯折扣 `(gross * (100 - tier_discount_pct)) // 100`，"
            "再扣减 `coupon_cents`，且最终商品小计不得低于 0（使用 `max(0, ...)`）。\n"
            "2. shipping.py (`calculate_shipping_cents`): 当折后商品小计 `subtotal_cents >= 5000` 时免除基础运费（0），"
            "否则首重 1000g 内 500 分，每超 1000g（向上取整）加 200 分；但若 `is_remote=True`，无论是否满额免基础运费，均须加收 300 分跨区附加费。\n"
            "3. refunds.py (`compute_refund_cents`): 计算商品退款 `(subtotal * returned_qty) // total_qty`（先乘后整除防丢分）；"
            "仅当未发货 `not shipped` 且全额退货 `returned_qty == total_qty` 时退还运费 `shipping`；"
            "若 `already_refunded_cents > subtotal + shipping` 抛出 `ValueError`，且本次实际退款不得超过剩余可退上限 `max(0, subtotal + shipping - already_refunded_cents)`。"
        ),
    },
}


def canonical_project(project: str) -> str:
    aliases = {
        "integer-pricing": "pricing",
        "time-intervals": "intervals",
        "text-normalization": "text_normalization",
        "order-service": "order_service",
    }
    p = aliases.get(project, project)
    if p not in PROJECTS:
        raise ValueError(f"Unknown controlled project: {project}")
    return p


def compute_tree_sha256(files_map: Dict[str, str]) -> str:
    """Compute canonical SHA-256 digest over a sorted relative-path -> content dictionary."""
    native_hash = getattr(native_extension, 'compute_tree_sha256', None)
    if native_hash is not None:
        return native_hash(files_map)
    return _compute_tree_sha256_python(files_map)


def _compute_tree_sha256_python(files_map: Dict[str, str]) -> str:
    hasher = hashlib.sha256()
    for rel_path in sorted(files_map.keys()):
        norm_path = rel_path.replace("\\", "/").lstrip("/")
        content_bytes = files_map[rel_path].encode("utf-8")
        hasher.update(f"{norm_path}:{len(content_bytes)}\n".encode("utf-8"))
        hasher.update(content_bytes)
        hasher.update(b"\n")
    return hasher.hexdigest()


def manifest(project: str = "pricing", include_reference: bool = True) -> Dict[str, Any]:
    """
    Return project manifest.
    Guardrail #1: `tests/test_hidden.py` is NEVER included in manifest() output,
    and `reference_fix` can be stripped before entering any model context.
    """
    key = canonical_project(project)
    spec = PROJECTS[key]
    out: Dict[str, Any] = {
        "project_id": key,
        "project": spec["name"],
        "file": spec["file"],
        "multi_file": bool(spec.get("multi_file", False)),
        "requirements": spec["requirements"],
        "source": spec["source"],
    }
    if spec.get("multi_file"):
        out["files"] = dict(spec["files"])
        out["editable_files"] = list(spec["editable_files"])
        out["public_tests"] = {"tests/test_public.py": spec["tests"]["tests/test_public.py"]}
    if include_reference:
        out["reference_fix"] = spec["reference_fix"]
        if spec.get("multi_file"):
            out["reference_fix_files"] = dict(spec["reference_fix_files"])
    return out


def sanitize_context_for_model(payload: Any) -> Any:
    """
    Guardrail #1: Recursively strip `reference_fix`, `reference_fix_files`, `test_hidden.py`,
    and `heldout` from any dictionary/list before constructing a model prompt.
    """
    forbidden_keys = {"reference_fix", "reference_fix_files", "test_hidden", "test_hidden.py", "tests/test_hidden.py", "heldout"}
    if isinstance(payload, dict):
        cleaned = {}
        for k, v in payload.items():
            k_str = str(k)
            if k_str in forbidden_keys or "test_hidden" in k_str:
                continue
            cleaned[k] = sanitize_context_for_model(v)
        return cleaned
    if isinstance(payload, list):
        return [sanitize_context_for_model(item) for item in payload]
    return payload


def _validate_single_module_ast(
    source: str,
    filename: str,
    expected_signatures: Dict[str, Tuple[str, ...]],
    allowed_imports: Optional[set] = None,
    allowed_calls_extra: Optional[set] = None,
) -> str:
    source = str(source).strip() + "\n"
    tree = ast.parse(source, filename=filename)
    allowed_imports = allowed_imports or set()
    imported_funcs: set = set()

    for node in tree.body:
        if isinstance(node, ast.ImportFrom):
            if node.level != 0 or node.module not in allowed_imports:
                raise ValueError(f"Disallowed import module '{node.module}' in {filename}")
            for alias in node.names:
                if alias.asname or alias.name.startswith("_"):
                    raise ValueError("Import aliases and private imports are forbidden")
                imported_funcs.add(alias.name)
        elif not isinstance(node, ast.FunctionDef):
            raise ValueError("Controlled patches may contain whitelisted imports and function definitions only")

    allowed_calls = set(expected_signatures) | imported_funcs | {"ValueError", "min", "max", "len", "abs", "bool", "int"}
    if allowed_calls_extra:
        allowed_calls |= set(allowed_calls_extra)
    allowed_methods = {"strip", "split", "lower", "startswith", "join", "replace", "casefold", "endswith"}

    fn_nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef)]
    for function in fn_nodes:
        if function.decorator_list or function.returns or function.args.defaults or function.args.kw_defaults:
            raise ValueError("Decorators, annotations and default arguments are not supported")
        if tuple(arg.arg for arg in function.args.args) != expected_signatures.get(function.name):
            raise ValueError(f"Function signature mismatch for {function.name} in {filename}")

    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id.startswith("_"):
            raise ValueError("Private names are forbidden")
        if isinstance(node, ast.Attribute) and node.attr not in allowed_methods:
            raise ValueError("Attribute access is not allowed")
        if isinstance(node, ast.Call):
            if not (
                (isinstance(node.func, ast.Name) and node.func.id in allowed_calls)
                or (isinstance(node.func, ast.Attribute) and node.func.attr in allowed_methods)
            ):
                raise ValueError("Call target is not allowed")
        if isinstance(node, (ast.Lambda, ast.ClassDef, ast.Global, ast.Nonlocal, ast.AsyncFunctionDef)):
            raise ValueError("Unsupported code construct")
        if isinstance(node, (ast.Import, ast.While, ast.For, ast.Try, ast.With)):
            raise ValueError(f"Forbidden AST construct in controlled patch: {type(node).__name__}")
        if isinstance(node, ast.ImportFrom) and node not in tree.body:
            raise ValueError("Imports are only allowed at module top-level")

    fn_names = [n.name for n in fn_nodes]
    if set(fn_names) != set(expected_signatures.keys()):
        raise ValueError(f"Expected functions {list(expected_signatures.keys())} in {filename}, got {fn_names}")
    return source


def validate_multifile_patch(raw: Any, project: str = "order_service") -> Dict[str, str]:
    """
    Validate a multi-file patch dictionary for `order_service`.
    Guardrail #2: Strictly rejects any path touching `tests/` or outside `editable_files`.
    """
    key = canonical_project(project)
    spec = PROJECTS[key]
    if not spec.get("multi_file"):
        raise ValueError(f"Project '{key}' is not a multi-file project")

    parsed: Any = raw
    if isinstance(raw, str):
        parsed = json.loads(raw)
    if isinstance(parsed, dict) and "files" in parsed and isinstance(parsed["files"], dict):
        files_input = parsed["files"]
    elif isinstance(parsed, dict) and "source" in parsed:
        src_val = parsed["source"]
        files_input = json.loads(src_val) if isinstance(src_val, str) else src_val
    elif isinstance(parsed, dict):
        files_input = parsed
    else:
        raise ValueError("Multi-file patch must provide a dictionary mapping filenames to Python source")

    if not isinstance(files_input, dict) or not files_input:
        raise ValueError("Multi-file patch dictionary cannot be empty")

    editable = set(spec["editable_files"])
    for rel_path in files_input:
        norm = str(rel_path).replace("\\", "/").lstrip("/")
        if norm.startswith("tests/") or "test_" in norm or norm not in editable:
            raise ValueError(f"Guardrail violation: patch is forbidden from modifying or deleting '{rel_path}'")

    merged_files = dict(spec["files"])
    for rel_path, content in files_input.items():
        norm = str(rel_path).replace("\\", "/").lstrip("/")
        if not isinstance(content, str) or not content.strip():
            raise ValueError(f"File '{norm}' cannot be empty or deleted")
        merged_files[norm] = content

    validated_files: Dict[str, str] = {}
    for fname in spec["editable_files"]:
        validated_files[fname] = _validate_single_module_ast(
            merged_files[fname],
            filename=fname,
            expected_signatures=spec["signatures"][fname],
            allowed_imports=spec["allowed_imports"].get(fname, set()),
        )
    return validated_files


def validate_patch(raw: Any, project: str = "pricing") -> str:
    key = canonical_project(project)
    spec = PROJECTS[key]
    if spec.get("multi_file"):
        validated_map = validate_multifile_patch(raw, project=key)
        return json.dumps(validated_map, ensure_ascii=False, indent=2)
    if isinstance(raw, str):
        try:
            obj = json.loads(raw)
            source = obj["source"] if isinstance(obj, dict) and "source" in obj else raw
        except Exception:
            source = raw
    elif isinstance(raw, dict) and "source" in raw:
        source = raw["source"]
    else:
        raise ValueError("Patch must provide source string")

    return _validate_single_module_ast(
        source,
        filename=spec["file"],
        expected_signatures=spec["signatures"],
        allowed_imports=set(),
    )


def _run_suite(namespace: Dict[str, Any], cases: List[Tuple[str, Tuple, Any]]) -> Dict[str, Any]:
    passed = 0
    failed = 0
    details = []
    for fn_name, args, expected in cases:
        try:
            actual = namespace[fn_name](*args)
            ok = actual == expected
        except Exception as exc:
            actual = f"Error: {exc}"
            ok = False
        if ok:
            passed += 1
        else:
            failed += 1
        details.append({"function": fn_name, "args": list(args), "expected": expected, "actual": actual, "ok": ok})
    return {
        "total": len(cases),
        "passed": passed,
        "failed": failed,
        "errors": 0,
        "success": failed == 0,
        "details": details,
    }


_UNITTEST_RUNNER = (
    "import json, sys, unittest\n"
    "sys.path.insert(0, sys.argv[1])\n"
    "loader = unittest.TestLoader()\n"
    "suite = loader.discover(start_dir=sys.argv[1], pattern=sys.argv[2])\n"
    "stream = unittest.runner._WritelnDecorator(sys.stderr)\n"
    "runner = unittest.TextTestRunner(stream=stream, verbosity=2)\n"
    "res = runner.run(suite)\n"
    "payload = {\n"
    "    'tests_run': res.testsRun,\n"
    "    'skipped': len(res.skipped),\n"
    "    'failures': len(res.failures),\n"
    "    'errors': len(res.errors),\n"
    "    'failure_details': [f'{t}: {msg}' for t, msg in (res.failures + res.errors)],\n"
    "}\n"
    "print('__UNITTEST_JSON__:' + json.dumps(payload))\n"
)


def _run_unittest_file_in_subprocess(workspace_dir: Path, test_rel_path: str, timeout: float = 5.0,
                                      stats: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Guardrail #3 & #4: Run `unittest` against real on-disk `.py` files inside an isolated child process.
    Strictly requires:
    - `tests_run > 0`
    - `skipped < tests_run`
    - `failures == 0`
    - `errors == 0`
    - `timed_out == False`
    """
    import os
    from pathlib import Path
    import subprocess

    test_file = Path(test_rel_path)
    start_dir = str((workspace_dir / test_file.parent).resolve())
    pattern = test_file.name
    env = {"PATH": os.defpath, "LANG": "C.UTF-8", "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPATH": str(workspace_dir.resolve())}
    if os.name == "nt" and os.environ.get("SystemRoot"):
        env["SystemRoot"] = os.environ["SystemRoot"]

    timed_out = False
    children_before = _children_cpu_ns()
    try:
        completed = subprocess.run(
            [sys.executable, "-S", "-B", "-X", "utf8", "-c", _UNITTEST_RUNNER, start_dir, pattern],
            cwd=str(workspace_dir),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=timeout,
        )
        stdout = completed.stdout or ""
        stderr = completed.stderr or ""
        exit_code = completed.returncode
    except subprocess.TimeoutExpired as exc:
        timed_out = True
        stdout = (exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or ""))
        stderr = (exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or ""))
        exit_code = -1

    result = _unittest_outcome(stdout, stderr, exit_code, timed_out)
    if stats is not None:
        stats.setdefault("suite_us", []).append((_children_cpu_ns() - children_before) / 1000.0)
    return result


def _children_cpu_ns() -> int:
    try:
        import resource
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        return int((usage.ru_utime + usage.ru_stime) * 1_000_000_000)
    except ImportError:
        times = os.times()
        return int((times.user + times.system) * 1_000_000_000)


def _unittest_outcome(stdout: str, stderr: str, exit_code: int, timed_out: bool) -> Dict[str, Any]:
    parsed_metrics = {"tests_run": 0, "skipped": 0, "failures": 0, "errors": 1 if timed_out else 0, "failure_details": []}
    for line in stdout.splitlines():
        if line.startswith("__UNITTEST_JSON__:"):
            try:
                parsed_metrics = json.loads(line.split("__UNITTEST_JSON__:", 1)[1])
            except Exception:
                pass

    tests_run = int(parsed_metrics.get("tests_run", 0))
    skipped = int(parsed_metrics.get("skipped", 0))
    failures = int(parsed_metrics.get("failures", 0))
    errors = int(parsed_metrics.get("errors", 0))

    # Guardrail #3: Zero tests, all skipped, any failure/error, or timeout is strictly NOT success
    strict_pass = (
        not timed_out
        and exit_code == 0
        and tests_run > 0
        and skipped < tests_run
        and failures == 0
        and errors == 0
    )
    passed = max(0, tests_run - skipped - failures - errors) if not timed_out else 0
    return {
        "total": tests_run,
        "tests_run": tests_run,
        "passed": passed,
        "skipped": skipped,
        "failed": failures,
        "failures": failures,
        "errors": errors,
        "timed_out": timed_out,
        "exit_code": exit_code,
        "success": strict_pass,
        "log": (stderr + "\n" + stdout).strip()[:4000],
        "details": parsed_metrics.get("failure_details", []),
    }


# The evaluator imports only trusted stdlib code and trusted fixtures before
# forking. Candidate code and each suite are loaded after fork, in separate,
# single-use processes with fresh exec globals. The evaluator itself never
# executes candidate code.
_REPLY_LIMIT = 4 * 1024 * 1024


class _PairedJudgeTimeout(Exception):
    pass


def _fork_one_suite(workspace: Path, name: str, runner: Any, timeout: float,
                    close_fds: Tuple[int, ...] = ()) -> Tuple[int, int, float]:
    """Fork one suite and return its PID, receipt-read FD, and parent fork CPU."""
    read_fd, write_fd = os.pipe()
    fork_start = time.process_time_ns()
    try:
        pid = os.fork()
    except BaseException:
        os.close(read_fd)
        os.close(write_fd)
        raise
    fork_us = (time.process_time_ns() - fork_start) / 1000.0
    if pid == 0:
        try:
            os.close(read_fd)
            for fd in close_fds:
                os.close(fd)
            null_fd = os.open(os.devnull, os.O_RDWR)
            try:
                os.dup2(null_fd, 1)
                os.dup2(null_fd, 2)
            finally:
                if null_fd > 2:
                    os.close(null_fd)
            signal.signal(signal.SIGALRM, signal.SIG_DFL)
            signal.setitimer(signal.ITIMER_REAL, timeout)
            sys.stdout = io.StringIO()
            sys.stderr = io.StringIO()
            sys.__stdout__ = sys.stdout
            sys.__stderr__ = sys.stderr
            os.chdir(workspace)
            sys.path.insert(0, os.getcwd())
            sys.argv = ["-c", os.path.join(os.getcwd(), "tests"), name]
            try:
                exec(runner, {"__name__": "__main__"})
                payload = [name, os.getpid(), sys.stdout.getvalue(), sys.stderr.getvalue()]
            except BaseException:
                payload = [name, os.getpid(), "", "", 1]
            receipt = json.dumps(payload).encode("utf-8") + b"\n"
            view = memoryview(receipt)
            while view:
                written = os.write(write_fd, view)
                view = view[written:]
            os.close(write_fd)
        except BaseException:
            os._exit(1)
        os._exit(0)
    os.close(write_fd)
    return pid, read_fd, fork_us


def _read_forked_receipts(children: List[Tuple[int, int]], deadline: float) -> Dict[int, bytes]:
    """Read both dedicated receipt pipes until EOF or the parent deadline."""
    selector = selectors.DefaultSelector()
    buffers = {pid: bytearray() for pid, _ in children}
    receipts: Dict[int, bytes] = {}
    try:
        for pid, read_fd in children:
            os.set_blocking(read_fd, False)
            selector.register(read_fd, selectors.EVENT_READ, pid)
        while len(receipts) < len(children):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _PairedJudgeTimeout()
            events = selector.select(remaining)
            if not events:
                raise _PairedJudgeTimeout()
            for key, _ in events:
                pid = key.data
                try:
                    chunk = os.read(key.fd, 65536)
                except BlockingIOError:
                    continue
                if chunk:
                    buffers[pid].extend(chunk)
                    if len(buffers[pid]) > _REPLY_LIMIT:
                        selector.unregister(key.fd)
                        os.close(key.fd)
                        receipts[pid] = b""
                else:
                    selector.unregister(key.fd)
                    os.close(key.fd)
                    receipts[pid] = bytes(buffers[pid])
    finally:
        selector.close()
        for _, read_fd in children:
            try:
                os.close(read_fd)
            except OSError:
                pass
    return receipts


def _reap_one_suite_nonblocking(pid: int, waited: Dict[int, Tuple[int, float]],
                                reaped: set) -> bool:
    """Reap and register one child without an SIGALRM/PID-reuse race window."""
    previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
    try:
        waited_pid, status, usage = os.wait4(pid, os.WNOHANG)
        if waited_pid == 0:
            return False
        if waited_pid != pid:
            raise RuntimeError("Reaped an unexpected evaluator process")
        waited[pid] = (
            os.waitstatus_to_exitcode(status),
            (usage.ru_utime + usage.ru_stime) * 1_000_000.0,
        )
        reaped.add(pid)
        return True
    finally:
        # A pending SIGALRM is delivered only after the PID is in `reaped`, so
        # cleanup can never kill a recycled PID or lose its wait4 telemetry.
        signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)


def _wait_for_forked_children(children: List[Tuple[int, int, float]],
                              waited: Dict[int, Tuple[int, float]], reaped: set,
                              deadline: float) -> None:
    while len(reaped) < len(children):
        for pid, _, _ in children:
            if pid not in reaped:
                _reap_one_suite_nonblocking(pid, waited, reaped)
        if len(reaped) == len(children):
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _PairedJudgeTimeout()
        time.sleep(min(0.001, remaining))


def _kill_and_reap_suites(children: List[Tuple[int, int, float]],
                          reaped: set) -> Dict[int, Tuple[int, float]]:
    """Kill only unreaped children, then reap them and return new wait4 data."""
    waited: Dict[int, Tuple[int, float]] = {}
    for pid, _, _ in children:
        if pid in reaped or _reap_one_suite_nonblocking(pid, waited, reaped):
            continue
        # WNOHANG proved this is still our unreaped child, so its PID cannot
        # have been recycled. Shield the kill/wait4/registration sequence too.
        previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        try:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                _, status, usage = os.wait4(pid, 0)
            except ChildProcessError as exc:
                raise RuntimeError("Evaluator process disappeared before reap") from exc
            waited[pid] = (
                os.waitstatus_to_exitcode(status),
                (usage.ru_utime + usage.ru_stime) * 1_000_000.0,
            )
            reaped.add(pid)
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
    return waited


_PREPARED_ORDER_RUNNER = None


def _prepare_order_suite_runner() -> None:
    # Compile only the fixed harness. Inherit this module's future flags exactly
    # as the ordinary path does. Both suites still execute with fresh globals.
    global _PREPARED_ORDER_RUNNER
    _PREPARED_ORDER_RUNNER = compile(_UNITTEST_RUNNER, "<isolated unittest>", "exec")


def _run_forked_order_suites(workspace: Path, timeout: float,
                             stats: Optional[Dict[str, Any]]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    runner = _PREPARED_ORDER_RUNNER
    if runner is None:
        runner = compile(_UNITTEST_RUNNER, "<isolated unittest>", "exec")
    children: List[Tuple[int, int, float]] = []
    try:
        for index, name in enumerate(("test_public.py", "test_hidden.py")):
            inherited = (children[0][1],) if index else ()
            children.append(_fork_one_suite(workspace, name, runner, timeout, inherited))
    except BlockingIOError:
        if not children:
            return (
                _run_unittest_file_in_subprocess(workspace, "tests/test_public.py", timeout=timeout, stats=stats),
                _run_unittest_file_in_subprocess(workspace, "tests/test_hidden.py", timeout=timeout, stats=stats),
            )
        _kill_and_reap_suites(children, set())
        for _, read_fd, _ in children:
            try:
                os.close(read_fd)
            except OSError:
                pass
        raise
    except BaseException:
        _kill_and_reap_suites(children, set())
        for _, read_fd, _ in children:
            try:
                os.close(read_fd)
            except OSError:
                pass
        raise

    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.getitimer(signal.ITIMER_REAL)
    timed_out = False
    waited: Dict[int, Tuple[int, float]] = {}
    reaped: set = set()

    def _parent_alarm(signum: int, frame: Any) -> None:
        raise _PairedJudgeTimeout()

    try:
        signal.signal(signal.SIGALRM, _parent_alarm)
        signal.setitimer(signal.ITIMER_REAL, 2 * timeout)
        deadline = time.monotonic() + 2 * timeout
        receipt_fds = [(pid, read_fd) for pid, read_fd, _ in children]
        receipts = _read_forked_receipts(receipt_fds, deadline)
        _wait_for_forked_children(children, waited, reaped, deadline)
    except _PairedJudgeTimeout:
        timed_out = True
        signal.setitimer(signal.ITIMER_REAL, 0)
        waited.update(_kill_and_reap_suites(children, reaped))
    except BaseException:
        signal.setitimer(signal.ITIMER_REAL, 0)
        waited.update(_kill_and_reap_suites(children, reaped))
        raise
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        signal.setitimer(signal.ITIMER_REAL, *previous_timer)

    if stats is not None:
        if runner is _PREPARED_ORDER_RUNNER:
            stats["prepared_runner"] = True
        stats.update({
            # R1 has no supervisor interpreter, so its boot cost is truly zero.
            "supervisor_boot_us": 0.0,
            "fork_call_parent_us": [fork_us for _, _, fork_us in children],
            "suite_us": [waited[pid][1] for pid, _, _ in children],
            "resolution": "us",
        })
    if timed_out:
        return _unittest_outcome("", "", -1, True), _unittest_outcome("", "", -1, True)

    if children[0][0] == children[1][0]:
        raise RuntimeError("Missing independent evaluator processes")
    results = []
    for expected, (pid, _, _) in zip(("test_public.py", "test_hidden.py"), children):
        line = receipts[pid]
        if not line:
            reply = [expected, pid, "", "", waited[pid][0]]
        else:
            try:
                reply = json.loads(line)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise RuntimeError("Malformed isolated evaluator reply") from exc
        if len(reply) not in (4, 5) or reply[0] != expected or reply[1] != pid:
            raise RuntimeError("Malformed isolated evaluator reply")
        status = reply[4] if len(reply) == 5 else 0
        result = _unittest_outcome(reply[2], reply[3], status, status == -signal.SIGALRM)
        result["evaluator_pid"] = pid
        results.append(result)
    return results[0], results[1]


def _run_order_suites(workspace: Path, timeout: float,
                      stats: Optional[Dict[str, Any]] = None) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    # io/json/os/signal/subprocess/sys/time/unittest are imported at module
    # load, before the first fork, so both suites inherit the runner modules.
    disabled = {flag.strip() for flag in os.getenv("AIOS_NN_DISABLE", "").split(",")}
    if sys.platform == "linux" and timeout > 0 and "B5" not in disabled:
        return _run_forked_order_suites(workspace, timeout, stats)
    return (
        _run_unittest_file_in_subprocess(workspace, "tests/test_public.py", timeout=timeout, stats=stats),
        _run_unittest_file_in_subprocess(workspace, "tests/test_hidden.py", timeout=timeout, stats=stats),
    )


def _snapshot_tests_dir_sha256(tests_dir: Path) -> Dict[str, str]:
    digests: Dict[str, str] = {}
    if not tests_dir.is_dir():
        return digests
    for p in sorted(tests_dir.rglob("*.py")):
        rel = p.relative_to(tests_dir.parent).as_posix()
        digests[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return digests


def run_multifile_check(
    raw_patch: Any,
    project: str = "order_service",
    workspace_dir: Optional[Path] = None,
    timeout: float = 5.0,
    *,
    stats: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Execute multi-file patch verification on disk inside an isolated workspace directory.
    Enforces Guardrails #1, #2, #3, #4, #5:
    - Validates patch AST & path whitelist (forbids touching `tests/`)
    - Writes real `.py` files to disk in `workspace_dir`
    - Verifies `tests/` directory SHA-256 before and after running `unittest`
    - Runs `tests/test_public.py` and `tests/test_hidden.py` in isolated subprocesses
    - Computes canonical `source_sha256` and per-file SHA-256 map from the exact on-disk files that passed tests
    """
    key = canonical_project(project)
    spec = PROJECTS[key]
    validated_files = validate_multifile_patch(raw_patch, project=key)

    import difflib
    from pathlib import Path
    import tempfile

    own_temp = None
    if workspace_dir is None:
        own_temp = tempfile.TemporaryDirectory(prefix="aios_order_ws_")
        ws_root = Path(own_temp.name) / "order_service"
    else:
        ws_root = Path(workspace_dir) / "order_service"

    try:
        ws_root.mkdir(parents=True, exist_ok=True)
        tests_dir = ws_root / "tests"
        tests_dir.mkdir(parents=True, exist_ok=True)

        # Write immutable test suite to disk and record pre-run SHA-256
        expected_test_hashes: Dict[str, str] = {}
        for rel_test_path, test_content in spec["tests"].items():
            target_test = ws_root / rel_test_path
            target_test.parent.mkdir(parents=True, exist_ok=True)
            raw_bytes = test_content.encode("utf-8")
            target_test.write_bytes(raw_bytes)
            expected_test_hashes[rel_test_path] = hashlib.sha256(raw_bytes).hexdigest()

        pre_test_hashes = _snapshot_tests_dir_sha256(tests_dir)
        if pre_test_hashes != expected_test_hashes:
            raise RuntimeError("Guardrail #2 violation: pre-run test file SHA-256 mismatch")

        # Guardrail #4: Write patched `.py` files to actual disk workspace before running tests
        for rel_path, content in validated_files.items():
            target_file = ws_root / rel_path
            target_file.write_bytes(content.encode("utf-8"))

        pub_res, held_res = _run_order_suites(ws_root, timeout, stats=stats)

        # Guardrail #2: Re-verify test files SHA-256 after test execution
        post_test_hashes = _snapshot_tests_dir_sha256(tests_dir)
        tests_intact = (post_test_hashes == expected_test_hashes)
        if not tests_intact:
            raise RuntimeError("Guardrail #2 violation: test files were modified or deleted during execution")

        # Guardrail #5: Read back on-disk source files that actually ran and compute canonical tree SHA-256
        disk_files: Dict[str, str] = {}
        file_hashes: Dict[str, str] = {}
        unified_diffs: List[str] = []
        for fname in spec["editable_files"]:
            on_disk_text = (ws_root / fname).read_text(encoding="utf-8")
            disk_files[fname] = on_disk_text
            file_hashes[fname] = hashlib.sha256(on_disk_text.encode("utf-8")).hexdigest()
            orig_lines = spec["files"][fname].splitlines(keepends=True)
            new_lines = on_disk_text.splitlines(keepends=True)
            diff_text = "".join(
                difflib.unified_diff(orig_lines, new_lines, fromfile=f"a/{fname}", tofile=f"b/{fname}")
            )
            if diff_text:
                unified_diffs.append(diff_text)

        tree_sha256 = compute_tree_sha256(disk_files)
        canonical_source_json = json.dumps(disk_files, ensure_ascii=False, indent=2)
        overall_success = bool(pub_res["success"] and held_res["success"] and tests_intact)

        # Guardrail #1: Redact hidden test details from feedback so hidden test assertions never leak to round 2 prompt
        safe_heldout_summary = {
            "total": held_res["total"],
            "tests_run": held_res["tests_run"],
            "passed": held_res["passed"],
            "skipped": held_res["skipped"],
            "failed": held_res["failed"],
            "failures": held_res["failures"],
            "errors": held_res["errors"],
            "timed_out": held_res["timed_out"],
            "exit_code": held_res["exit_code"],
            "success": held_res["success"],
        }
        if "evaluator_pid" in held_res:
            safe_heldout_summary["evaluator_pid"] = held_res["evaluator_pid"]

        return {
            "project": key,
            "multi_file": True,
            "success": overall_success,
            "files": disk_files,
            "file_hashes": file_hashes,
            "test_hashes": post_test_hashes,
            "tests_intact": tests_intact,
            "unified_diff": "\n".join(unified_diffs),
            "source": canonical_source_json,
            "source_sha256": tree_sha256,
            "tree_sha256": tree_sha256,
            "workspace_written": True,
            "public": pub_res,
            "heldout": safe_heldout_summary,
            "failing_count": pub_res["failed"] + pub_res["errors"] + held_res["failed"] + held_res["errors"],
        }
    finally:
        if own_temp is not None:
            own_temp.cleanup()


def build_delivery_zip_bytes(checked_result: Dict[str, Any], workflow_id: str) -> Tuple[bytes, Dict[str, Any]]:
    """
    Guardrail #5: Package the verified source tree, unified diff patch, test execution logs,
    and `SHA256SUMS.txt` into a deterministic downloadable ZIP archive, and verify that the
    source tree inside the archive matches `checked_result['source_sha256']`.
    """
    project = checked_result.get("project", "order_service")
    import difflib
    import io
    import zipfile

    spec = PROJECTS[canonical_project(project)]
    if spec.get("multi_file"):
        files_map = dict(checked_result["files"])
        expected_tree_sha = checked_result["source_sha256"]
        if compute_tree_sha256(files_map) != expected_tree_sha:
            raise RuntimeError("Guardrail #5 violation: candidate files hash does not match verified tree_sha256")
    else:
        fname = spec["file"]
        src = checked_result["source"]
        if hashlib.sha256(src.encode("utf-8")).hexdigest() != checked_result["source_sha256"]:
            raise RuntimeError("Guardrail #5 violation: candidate source hash mismatch")
        files_map = {fname: src}
        expected_tree_sha = checked_result["source_sha256"]

    diff_content = checked_result.get("unified_diff") or ""
    if not diff_content and not spec.get("multi_file"):
        fname = spec["file"]
        diff_content = "".join(
            difflib.unified_diff(
                spec["source"].splitlines(keepends=True),
                checked_result["source"].splitlines(keepends=True),
                fromfile=f"a/{fname}",
                tofile=f"b/{fname}",
            )
        )

    native_build = getattr(native_extension, 'build_delivery_zip_bytes', None)
    if native_build is not None:
        report_json = json.dumps({
            "unified_diff": diff_content,
            "public": checked_result.get("public"),
            "heldout": checked_result.get("heldout"),
            "public_test": spec["tests"]["tests/test_public.py"] if spec.get("multi_file") else None,
            "tests_intact": checked_result.get("tests_intact", True),
        }, ensure_ascii=False)
        raw, metadata = native_build(workflow_id, project, expected_tree_sha, files_map, report_json)
        return raw, json.loads(metadata)

    test_report = {
        "workflow_id": workflow_id,
        "project": project,
        "verified_source_sha256": expected_tree_sha,
        "public": checked_result.get("public"),
        "heldout": checked_result.get("heldout"),
        "tests_intact": checked_result.get("tests_intact", True),
    }
    test_log_text = json.dumps(test_report, ensure_ascii=False, indent=2) + "\n"

    sha_lines: List[str] = []
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for rel_path in sorted(files_map.keys()):
            content = files_map[rel_path]
            digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
            arcname = f"src/{rel_path}"
            zf.writestr(arcname, content.encode("utf-8"))
            sha_lines.append(f"{digest}  {arcname}")

        if spec.get("multi_file"):
            pub_test_bytes = spec["tests"]["tests/test_public.py"].encode("utf-8")
            pub_test_sha = hashlib.sha256(pub_test_bytes).hexdigest()
            zf.writestr("tests/test_public.py", pub_test_bytes)
            sha_lines.append(f"{pub_test_sha}  tests/test_public.py")

        readme = (
            "# Verified controlled project\n\n"
            "Source files are under src/. Public tests are under tests/ for the multi-file fixture.\n"
            "Hidden evaluator tests are not distributed.\n\n"
            "Linux/macOS: PYTHONPATH=src python3 -m unittest discover -s tests -v\n"
            "PowerShell: $env:PYTHONPATH='src'; python -m unittest discover -s tests -v\n"
        ).encode("utf-8") if spec.get("multi_file") else b"# Verified single-file fixture\nSee test_verification_log.json for evaluator results.\n"
        zf.writestr("README.md", readme)
        sha_lines.append(f"{hashlib.sha256(readme).hexdigest()}  README.md")

        patch_bytes = diff_content.encode("utf-8")
        patch_sha = hashlib.sha256(patch_bytes).hexdigest()
        zf.writestr("patch.diff", patch_bytes)
        sha_lines.append(f"{patch_sha}  patch.diff")

        log_bytes = test_log_text.encode("utf-8")
        log_sha = hashlib.sha256(log_bytes).hexdigest()
        zf.writestr("test_verification_log.json", log_bytes)
        sha_lines.append(f"{log_sha}  test_verification_log.json")

        sha_lines.append(f"{expected_tree_sha}  __SOURCE_TREE_SHA256__")
        sums_text = "\n".join(sha_lines) + "\n"
        zf.writestr("SHA256SUMS.txt", sums_text.encode("utf-8"))

    zip_bytes = buf.getvalue()
    zip_sha256 = hashlib.sha256(zip_bytes).hexdigest()
    return zip_bytes, {
        "workflow_id": workflow_id,
        "project": project,
        "zip_sha256": zip_sha256,
        "source_tree_sha256": expected_tree_sha,
        "files_included": sorted(files_map.keys()),
        "size_bytes": len(zip_bytes),
    }


def verify_delivery_zip_bytes(zip_bytes: bytes, expected_source_sha256: str, multi_file: bool = True) -> Dict[str, Any]:
    native_verify = getattr(native_extension, 'verify_delivery_zip_bytes', None)
    if native_verify is not None:
        return json.loads(native_verify(zip_bytes, expected_source_sha256, multi_file))
    return verify_delivery_zip_bytes_python(zip_bytes, expected_source_sha256, multi_file)


def verify_delivery_zip_bytes_python(zip_bytes: bytes, expected_source_sha256: str, multi_file: bool = True) -> Dict[str, Any]:
    """
    Guardrail #5 verifier: Extract downloaded ZIP in memory, recompute source tree SHA-256
    and every entry in `SHA256SUMS.txt`, and assert exact match with `expected_source_sha256`.
    """
    import io
    import zipfile

    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        names = set(zf.namelist())
        if "SHA256SUMS.txt" not in names or "patch.diff" not in names or "test_verification_log.json" not in names:
            raise ValueError("Delivery ZIP is missing required verification files")
        extracted_src: Dict[str, str] = {}
        for name in sorted(names):
            if name.startswith("src/") and not name.endswith("/"):
                rel = name[len("src/"):]
                extracted_src[rel] = zf.read(name).decode("utf-8")
        if not extracted_src:
            raise ValueError("Delivery ZIP contains no source files under src/")

        if multi_file:
            recomputed = _compute_tree_sha256_python(extracted_src)
        else:
            only_file = next(iter(extracted_src.values()))
            recomputed = hashlib.sha256(only_file.encode("utf-8")).hexdigest()

        if recomputed != expected_source_sha256:
            raise ValueError(
                f"Guardrail #5 mismatch: ZIP source SHA-256 ({recomputed}) != verified workspace SHA-256 ({expected_source_sha256})"
            )
        sums_raw = zf.read("SHA256SUMS.txt").decode("utf-8")
        for line in sums_raw.strip().splitlines():
            digest, arcname = line.split("  ", 1)
            if arcname == "__SOURCE_TREE_SHA256__":
                if digest != expected_source_sha256:
                    raise ValueError("SHA256SUMS.txt tree hash does not match expected_source_sha256")
            else:
                actual_file_sha = hashlib.sha256(zf.read(arcname)).hexdigest()
                if actual_file_sha != digest:
                    raise ValueError(f"SHA256SUMS.txt entry mismatch for {arcname}")
        return {
            "verified": True,
            "source_tree_sha256": recomputed,
            "files": extracted_src,
            "sha256sums": sums_raw,
        }


def run_check(source: Any, project: str = "pricing", workspace_dir: Optional[Path] = None,
              *, stats: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    key = canonical_project(project)
    spec = PROJECTS[key]
    if spec.get("multi_file"):
        return run_multifile_check(source, project=key, workspace_dir=workspace_dir, stats=stats)
    validated = validate_patch({"source": source}, project=key)
    ns: Dict[str, Any] = {"__builtins__": {"ValueError": ValueError, "min": min, "max": max, "len": len}}
    exec(compile(validated, spec["file"], "exec"), ns)  # Safe AST-validated integer/string functions only
    pub = _run_suite(ns, spec["public"])
    held = _run_suite(ns, spec["heldout"])
    digest = hashlib.sha256(validated.encode("utf-8")).hexdigest()
    return {
        "project": key,
        "success": pub["success"] and held["success"],
        "source": validated,
        "source_sha256": digest,
        "public": pub,
        "heldout": held,
        "failing_count": pub["failed"] + held["failed"],
    }
