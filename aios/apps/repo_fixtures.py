"""Real multi-file Python repositories and sandboxed test/ZIP verification helpers.

Four distinct, multi-module repositories (`order_service`, `inventory_ledger`,
`rate_gateway`, `invoice_engine`), each containing 3 interdependent source
modules under `src/<pkg>/`, public + hidden `unittest` suites, a Stage 1
multi-file bug set, and a Stage 2 incremental requirement change affecting ONLY
one module so downstream unaffected modules exercise verifiable VEC reuse.
"""
from __future__ import annotations

import ast
import difflib
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any, Dict, List, Optional, Tuple
import zipfile


REPO_ROOT = Path(__file__).resolve().parents[2]


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def compute_tree_sha256(files: Dict[str, str]) -> str:
    h = hashlib.sha256()
    for rel in sorted(files):
        h.update(rel.encode("utf-8"))
        h.update(b"\x00")
        h.update(files[rel].encode("utf-8"))
        h.update(b"\x00")
    return h.hexdigest()


REPOS: Dict[str, Dict[str, Any]] = {
    "order_service": {
        "package": "order_service",
        "summary": "E-commerce pricing, weight/remote shipping, and capped prorated refund service.",
        "editable_files": [
            "src/order_service/pricing.py",
            "src/order_service/shipping.py",
            "src/order_service/refunds.py",
        ],
        "stage1_spec": (
            "1) pricing.py: apply percentage tier_discount_pct BEFORE coupon_cents and floor at 0.\n"
            "2) shipping.py: subtotal_cents >= 5000 waives base shipping (500 + extra_kg*200) while keeping 300 remote fee.\n"
            "3) refunds.py: prorate (subtotal * returned_qty) // total_qty cleanly, refund shipping on unshipped full return, cap at total_paid - already_refunded_cents, and raise ValueError if already_refunded_cents > total_paid."
        ),
        "stage2_spec": (
            "Requirement revision (shipping only): free base shipping threshold rises from 5000 to 7500 cents "
            "(subtotal_cents >= 7500). pricing.py and refunds.py logic remains unchanged."
        ),
        "stage2_affected_files": ["src/order_service/shipping.py"],
        "broken_files": {
            "src/order_service/__init__.py": (
                "from .pricing import line_subtotal_cents\n"
                "from .shipping import calculate_shipping_cents\n"
                "from .refunds import compute_refund_cents\n"
            ),
            "src/order_service/pricing.py": (
                "def line_subtotal_cents(unit_cents, quantity, tier_discount_pct, coupon_cents):\n"
                "    if unit_cents < 0 or quantity <= 0 or tier_discount_pct < 0 or tier_discount_pct > 100 or coupon_cents < 0:\n"
                '        raise ValueError("invalid pricing input")\n'
                "    gross = unit_cents * quantity\n"
                "    # BUG: applies coupon before percentage tier discount and allows negative subtotal\n"
                "    return ((gross - coupon_cents) * (100 - tier_discount_pct)) // 100\n"
            ),
            "src/order_service/shipping.py": (
                "def calculate_shipping_cents(subtotal_cents, weight_grams, is_remote):\n"
                "    if subtotal_cents < 0 or weight_grams <= 0:\n"
                '        raise ValueError("invalid shipping input")\n'
                "    # BUG: uses > 5000 instead of >= 5000 and waives remote surcharge\n"
                "    if subtotal_cents > 5000:\n"
                "        return 0\n"
                "    extra_kg = max(0, (weight_grams - 1000 + 999) // 1000)\n"
                "    return 500 + extra_kg * 200 + (300 if is_remote else 0)\n"
            ),
            "src/order_service/refunds.py": (
                "from .pricing import line_subtotal_cents\n"
                "from .shipping import calculate_shipping_cents\n\n"
                "def compute_refund_cents(\n"
                "    unit_cents,\n"
                "    total_qty,\n"
                "    returned_qty,\n"
                "    tier_discount_pct,\n"
                "    coupon_cents,\n"
                "    weight_grams,\n"
                "    is_remote,\n"
                "    shipped,\n"
                "    already_refunded_cents,\n"
                "):\n"
                "    if returned_qty <= 0 or returned_qty > total_qty or already_refunded_cents < 0:\n"
                '        raise ValueError("invalid refund input")\n'
                "    subtotal = line_subtotal_cents(unit_cents, total_qty, tier_discount_pct, coupon_cents)\n"
                "    shipping = calculate_shipping_cents(subtotal, weight_grams, is_remote)\n"
                "    # BUG: loses fractional cents, ignores unshipped shipping refund, ignores already_refunded_cents\n"
                "    return (subtotal // total_qty) * returned_qty + (0 if shipping >= 0 else 0)\n"
            ),
        },
        "reference_stage1": {
            "src/order_service/pricing.py": (
                "def line_subtotal_cents(unit_cents, quantity, tier_discount_pct, coupon_cents):\n"
                "    if unit_cents < 0 or quantity <= 0 or tier_discount_pct < 0 or tier_discount_pct > 100 or coupon_cents < 0:\n"
                '        raise ValueError("invalid pricing input")\n'
                "    gross = unit_cents * quantity\n"
                "    after_tier = (gross * (100 - tier_discount_pct)) // 100\n"
                "    return max(0, after_tier - coupon_cents)\n"
            ),
            "src/order_service/shipping.py": (
                "def calculate_shipping_cents(subtotal_cents, weight_grams, is_remote):\n"
                "    if subtotal_cents < 0 or weight_grams <= 0:\n"
                '        raise ValueError("invalid shipping input")\n'
                "    remote_fee = 300 if is_remote else 0\n"
                "    if subtotal_cents >= 5000:\n"
                "        return remote_fee\n"
                "    extra_kg = max(0, (weight_grams - 1000 + 999) // 1000)\n"
                "    return 500 + extra_kg * 200 + remote_fee\n"
            ),
            "src/order_service/refunds.py": (
                "from .pricing import line_subtotal_cents\n"
                "from .shipping import calculate_shipping_cents\n\n"
                "def compute_refund_cents(\n"
                "    unit_cents,\n"
                "    total_qty,\n"
                "    returned_qty,\n"
                "    tier_discount_pct,\n"
                "    coupon_cents,\n"
                "    weight_grams,\n"
                "    is_remote,\n"
                "    shipped,\n"
                "    already_refunded_cents,\n"
                "):\n"
                "    if returned_qty <= 0 or returned_qty > total_qty or already_refunded_cents < 0:\n"
                '        raise ValueError("invalid refund input")\n'
                "    subtotal = line_subtotal_cents(unit_cents, total_qty, tier_discount_pct, coupon_cents)\n"
                "    shipping = calculate_shipping_cents(subtotal, weight_grams, is_remote)\n"
                "    total_paid = subtotal + shipping\n"
                "    if already_refunded_cents > total_paid:\n"
                '        raise ValueError("invalid refund input")\n'
                "    item_refund = (subtotal * returned_qty) // total_qty\n"
                "    shipping_refund = shipping if (not shipped and returned_qty == total_qty) else 0\n"
                "    remaining = max(0, total_paid - already_refunded_cents)\n"
                "    return min(item_refund + shipping_refund, remaining)\n"
            ),
        },
        "reference_stage2": {
            "src/order_service/shipping.py": (
                "def calculate_shipping_cents(subtotal_cents, weight_grams, is_remote):\n"
                "    if subtotal_cents < 0 or weight_grams <= 0:\n"
                '        raise ValueError("invalid shipping input")\n'
                "    remote_fee = 300 if is_remote else 0\n"
                "    if subtotal_cents >= 7500:\n"
                "        return remote_fee\n"
                "    extra_kg = max(0, (weight_grams - 1000 + 999) // 1000)\n"
                "    return 500 + extra_kg * 200 + remote_fee\n"
            ),
        },
        "tests_stage1": {
            "tests/test_public.py": (
                "import unittest\n"
                "from order_service import line_subtotal_cents, calculate_shipping_cents, compute_refund_cents\n\n"
                "class TestOrderServicePublic(unittest.TestCase):\n"
                "    def test_pricing_and_free_shipping(self):\n"
                "        sub = line_subtotal_cents(3000, 2, 10, 400)\n"
                "        self.assertEqual(sub, 5000)\n"
                "        self.assertEqual(calculate_shipping_cents(sub, 1500, False), 0)\n"
                "        self.assertEqual(calculate_shipping_cents(sub, 1500, True), 300)\n\n"
                "    def test_refund_proration_and_shipping(self):\n"
                "        self.assertEqual(compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, False, 0), 5300)\n"
                "        self.assertEqual(compute_refund_cents(100, 3, 2, 33, 0, 500, False, True, 0), 134)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from order_service import line_subtotal_cents, calculate_shipping_cents, compute_refund_cents\n\n"
                "class TestOrderServiceHidden(unittest.TestCase):\n"
                "    def test_floor_at_zero_and_weight_shipping(self):\n"
                "        self.assertEqual(line_subtotal_cents(500, 1, 20, 999), 0)\n"
                "        self.assertEqual(calculate_shipping_cents(0, 2500, False), 900)\n\n"
                "    def test_refund_caps_and_errors(self):\n"
                "        self.assertEqual(compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, True, 4800), 500)\n"
                "        with self.assertRaises(ValueError):\n"
                "            compute_refund_cents(3000, 2, 2, 10, 400, 1500, True, True, 6000)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
        "tests_stage2": {
            "tests/test_public.py": (
                "import unittest\n"
                "from order_service import line_subtotal_cents, calculate_shipping_cents, compute_refund_cents\n\n"
                "class TestOrderServiceStage2Public(unittest.TestCase):\n"
                "    def test_updated_7500_threshold(self):\n"
                "        sub_low = line_subtotal_cents(3000, 2, 10, 400)\n"
                "        self.assertEqual(sub_low, 5000)\n"
                "        self.assertEqual(calculate_shipping_cents(sub_low, 1500, False), 700)\n"
                "        sub_high = line_subtotal_cents(4500, 2, 10, 600)\n"
                "        self.assertEqual(sub_high, 7500)\n"
                "        self.assertEqual(calculate_shipping_cents(sub_high, 1500, True), 300)\n\n"
                "    def test_refund_uses_new_shipping(self):\n"
                "        self.assertEqual(compute_refund_cents(3000, 2, 2, 10, 400, 1500, False, False, 0), 5700)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from order_service import calculate_shipping_cents, compute_refund_cents\n\n"
                "class TestOrderServiceStage2Hidden(unittest.TestCase):\n"
                "    def test_boundary_7499_vs_7500(self):\n"
                "        self.assertEqual(calculate_shipping_cents(7499, 1000, False), 500)\n"
                "        self.assertEqual(calculate_shipping_cents(7500, 1000, False), 0)\n"
                "        self.assertEqual(compute_refund_cents(4500, 2, 2, 10, 600, 1500, True, True, 7600), 200)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
    },
    "inventory_ledger": {
        "package": "inventory_ledger",
        "summary": "Warehouse stock availability, TTL reservation expiry, and multi-ledger reconciliation.",
        "editable_files": [
            "src/inventory_ledger/stock.py",
            "src/inventory_ledger/reservations.py",
            "src/inventory_ledger/reconcile.py",
        ],
        "stage1_spec": (
            "1) stock.py: compute available_units = max(0, on_hand - active_reserved - damaged); reserve_units rejects qty <= 0 or qty > available.\n"
            "2) reservations.py: is_expired_hold(created_at, ttl_secs, now_ts, grace_secs=0) returns now_ts >= created_at + ttl_secs + grace_secs; active_reserved_total ignores expired or released holds.\n"
            "3) reconcile.py: physical_drift(on_hand, damaged, counted_physical) equals counted_physical - (on_hand - damaged) and net_sellable(on_hand, damaged, holds, now_ts, grace_secs=0) matches available_units."
        ),
        "stage2_spec": (
            "Requirement revision (reservations only): default grace_secs in is_expired_hold and active_reserved_total must include grace_secs consistently when passed (already supported) AND strict boundary check enforces ttl_secs + grace_secs + 60 cooldown extension when hold['extended'] is True."
        ),
        "stage2_affected_files": ["src/inventory_ledger/reservations.py"],
        "broken_files": {
            "src/inventory_ledger/__init__.py": (
                "from .stock import available_units, reserve_units\n"
                "from .reservations import is_expired_hold, active_reserved_total\n"
                "from .reconcile import physical_drift, net_sellable\n"
            ),
            "src/inventory_ledger/stock.py": (
                "def available_units(on_hand, reserved, damaged):\n"
                "    if on_hand < 0 or reserved < 0 or damaged < 0:\n"
                '        raise ValueError("negative stock count")\n'
                "    # BUG: forgets damaged and returns negative instead of clamping at 0\n"
                "    return on_hand - reserved\n\n"
                "def reserve_units(on_hand, reserved, damaged, qty):\n"
                "    if qty <= 0:\n"
                '        raise ValueError("qty must be positive")\n'
                "    avail = available_units(on_hand, reserved, damaged)\n"
                "    # BUG: allows reserving more than available when ==\n"
                "    if qty >= avail:\n"
                '        raise ValueError("insufficient stock")\n'
                "    return reserved + qty\n"
            ),
            "src/inventory_ledger/reservations.py": (
                "def is_expired_hold(created_at, ttl_secs, now_ts, grace_secs=0, extended=False):\n"
                "    if created_at < 0 or ttl_secs < 0 or now_ts < 0 or grace_secs < 0:\n"
                '        raise ValueError("invalid hold timestamp")\n'
                "    # BUG: strict > misses exact boundary and ignores grace_secs\n"
                "    return now_ts > created_at + ttl_secs\n\n"
                "def active_reserved_total(holds, now_ts, grace_secs=0):\n"
                "    # BUG: counts released and expired holds\n"
                "    return sum(int(h['qty']) for h in holds)\n"
            ),
            "src/inventory_ledger/reconcile.py": (
                "from .reservations import active_reserved_total\n"
                "from .stock import available_units\n\n"
                "def physical_drift(on_hand, damaged, counted_physical):\n"
                "    if on_hand < 0 or damaged < 0 or counted_physical < 0:\n"
                '        raise ValueError("negative count")\n'
                "    # BUG: compares against on_hand without subtracting damaged\n"
                "    return counted_physical - on_hand\n\n"
                "def net_sellable(on_hand, damaged, holds, now_ts, grace_secs=0):\n"
                "    reserved = active_reserved_total(holds, now_ts, grace_secs=grace_secs)\n"
                "    return available_units(on_hand, reserved, damaged)\n"
            ),
        },
        "reference_stage1": {
            "src/inventory_ledger/stock.py": (
                "def available_units(on_hand, reserved, damaged):\n"
                "    if on_hand < 0 or reserved < 0 or damaged < 0:\n"
                '        raise ValueError("negative stock count")\n'
                "    return max(0, on_hand - reserved - damaged)\n\n"
                "def reserve_units(on_hand, reserved, damaged, qty):\n"
                "    if qty <= 0:\n"
                '        raise ValueError("qty must be positive")\n'
                "    avail = available_units(on_hand, reserved, damaged)\n"
                "    if qty > avail:\n"
                '        raise ValueError("insufficient stock")\n'
                "    return reserved + qty\n"
            ),
            "src/inventory_ledger/reservations.py": (
                "def is_expired_hold(created_at, ttl_secs, now_ts, grace_secs=0, extended=False):\n"
                "    if created_at < 0 or ttl_secs < 0 or now_ts < 0 or grace_secs < 0:\n"
                '        raise ValueError("invalid hold timestamp")\n'
                "    return now_ts >= created_at + ttl_secs + grace_secs\n\n"
                "def active_reserved_total(holds, now_ts, grace_secs=0):\n"
                "    total = 0\n"
                "    for h in holds:\n"
                "        if h.get('released'):\n"
                "            continue\n"
                "        if not is_expired_hold(h['created_at'], h['ttl_secs'], now_ts, grace_secs=grace_secs, extended=bool(h.get('extended', False))):\n"
                "            total += int(h['qty'])\n"
                "    return total\n"
            ),
            "src/inventory_ledger/reconcile.py": (
                "from .reservations import active_reserved_total\n"
                "from .stock import available_units\n\n"
                "def physical_drift(on_hand, damaged, counted_physical):\n"
                "    if on_hand < 0 or damaged < 0 or counted_physical < 0:\n"
                '        raise ValueError("negative count")\n'
                "    expected = max(0, on_hand - damaged)\n"
                "    return counted_physical - expected\n\n"
                "def net_sellable(on_hand, damaged, holds, now_ts, grace_secs=0):\n"
                "    reserved = active_reserved_total(holds, now_ts, grace_secs=grace_secs)\n"
                "    return available_units(on_hand, reserved, damaged)\n"
            ),
        },
        "reference_stage2": {
            "src/inventory_ledger/reservations.py": (
                "def is_expired_hold(created_at, ttl_secs, now_ts, grace_secs=0, extended=False):\n"
                "    if created_at < 0 or ttl_secs < 0 or now_ts < 0 or grace_secs < 0:\n"
                '        raise ValueError("invalid hold timestamp")\n'
                "    bonus = 60 if extended else 0\n"
                "    return now_ts >= created_at + ttl_secs + grace_secs + bonus\n\n"
                "def active_reserved_total(holds, now_ts, grace_secs=0):\n"
                "    total = 0\n"
                "    for h in holds:\n"
                "        if h.get('released'):\n"
                "            continue\n"
                "        if not is_expired_hold(h['created_at'], h['ttl_secs'], now_ts, grace_secs=grace_secs, extended=bool(h.get('extended', False))):\n"
                "            total += int(h['qty'])\n"
                "    return total\n"
            ),
        },
        "tests_stage1": {
            "tests/test_public.py": (
                "import unittest\n"
                "from inventory_ledger import available_units, reserve_units, is_expired_hold, active_reserved_total, physical_drift, net_sellable\n\n"
                "class TestInventoryPublic(unittest.TestCase):\n"
                "    def test_stock_and_holds(self):\n"
                "        self.assertEqual(available_units(100, 15, 5), 80)\n"
                "        self.assertEqual(reserve_units(100, 15, 5, 80), 95)\n"
                "        self.assertTrue(is_expired_hold(100, 30, 140, grace_secs=10))\n"
                "        holds = [\n"
                "            {'qty': 10, 'created_at': 100, 'ttl_secs': 50, 'released': False},\n"
                "            {'qty': 20, 'created_at': 100, 'ttl_secs': 20, 'released': False},\n"
                "            {'qty': 5, 'created_at': 100, 'ttl_secs': 50, 'released': True},\n"
                "        ]\n"
                "        self.assertEqual(active_reserved_total(holds, 130), 10)\n"
                "        self.assertEqual(net_sellable(50, 5, holds, 130), 35)\n"
                "        self.assertEqual(physical_drift(50, 5, 45), 0)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from inventory_ledger import available_units, reserve_units, physical_drift\n\n"
                "class TestInventoryHidden(unittest.TestCase):\n"
                "    def test_clamp_and_errors(self):\n"
                "        self.assertEqual(available_units(10, 8, 5), 0)\n"
                "        with self.assertRaises(ValueError):\n"
                "            reserve_units(10, 4, 2, 5)\n"
                "        self.assertEqual(physical_drift(20, 4, 15), -1)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
        "tests_stage2": {
            "tests/test_public.py": (
                "import unittest\n"
                "from inventory_ledger import is_expired_hold, active_reserved_total, net_sellable\n\n"
                "class TestInventoryStage2Public(unittest.TestCase):\n"
                "    def test_extended_cooldown(self):\n"
                "        self.assertFalse(is_expired_hold(100, 30, 180, grace_secs=10, extended=True))\n"
                "        self.assertTrue(is_expired_hold(100, 30, 200, grace_secs=10, extended=True))\n"
                "        holds = [{'qty': 12, 'created_at': 100, 'ttl_secs': 30, 'released': False, 'extended': True}]\n"
                "        self.assertEqual(active_reserved_total(holds, 180, grace_secs=10), 12)\n"
                "        self.assertEqual(net_sellable(50, 5, holds, 180, grace_secs=10), 33)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from inventory_ledger import is_expired_hold, net_sellable\n\n"
                "class TestInventoryStage2Hidden(unittest.TestCase):\n"
                "    def test_exact_extended_boundary(self):\n"
                "        self.assertTrue(is_expired_hold(100, 30, 200, grace_secs=10, extended=True))\n"
                "        holds = [{'qty': 12, 'created_at': 100, 'ttl_secs': 30, 'released': False, 'extended': True}]\n"
                "        self.assertEqual(net_sellable(50, 5, holds, 200, grace_secs=10), 45)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
    },
    "rate_gateway": {
        "package": "rate_gateway",
        "summary": "Multi-tenant token bucket limiter, tenant burst policy, and healthy gateway router.",
        "editable_files": [
            "src/rate_gateway/tokens.py",
            "src/rate_gateway/policy.py",
            "src/rate_gateway/router.py",
        ],
        "stage1_spec": (
            "1) tokens.py: refill_tokens caps at burst_cap; consume_tokens rejects cost <= 0 and returns (False, balance) without mutating when insufficient.\n"
            "2) policy.py: effective_burst_cap(base_cap, tier, congested) doubles cap for 'enterprise' unless congested (then 1x), and keeps 1x for 'standard' (min 1).\n"
            "3) router.py: route_request picks first healthy backend whose queue_depth < max_queue, calls consume_tokens against policy burst cap, and returns {'backend': name, 'remaining': new_bal}, or {'backend': None, 'reason': 'no_healthy_backend', 'remaining': updated} when no backend is healthy/available, or {'backend': None, 'reason': 'rate_limited', 'remaining': updated} when tokens are insufficient."
        ),
        "stage2_spec": (
            "Requirement revision (policy only): 'enterprise' uncongested burst multiplier increases from 2x to 3x base_cap. tokens.py and router.py stay untouched."
        ),
        "stage2_affected_files": ["src/rate_gateway/policy.py"],
        "broken_files": {
            "src/rate_gateway/__init__.py": (
                "from .tokens import refill_tokens, consume_tokens\n"
                "from .policy import effective_burst_cap\n"
                "from .router import route_request\n"
            ),
            "src/rate_gateway/tokens.py": (
                "def refill_tokens(balance, elapsed_secs, rate_per_sec, burst_cap):\n"
                "    if balance < 0 or elapsed_secs < 0 or rate_per_sec < 0 or burst_cap <= 0:\n"
                '        raise ValueError("invalid token parameters")\n'
                "    # BUG: fails to clamp added tokens to burst_cap\n"
                "    return balance + int(elapsed_secs * rate_per_sec)\n\n"
                "def consume_tokens(balance, cost):\n"
                "    if cost <= 0 or balance < 0:\n"
                '        raise ValueError("invalid consume request")\n'
                "    # BUG: allows negative overdraft balance\n"
                "    return True, balance - cost\n"
            ),
            "src/rate_gateway/policy.py": (
                "def effective_burst_cap(base_cap, tier, congested):\n"
                "    if base_cap <= 0:\n"
                '        raise ValueError("invalid base_cap")\n'
                "    # BUG: always returns base_cap even for uncongested enterprise\n"
                "    return base_cap\n"
            ),
            "src/rate_gateway/router.py": (
                "from .policy import effective_burst_cap\n"
                "from .tokens import refill_tokens, consume_tokens\n\n"
                "def route_request(balance, elapsed_secs, rate_per_sec, base_cap, tier, cost, backends):\n"
                "    cap = effective_burst_cap(base_cap, tier, congested=False)\n"
                "    updated = refill_tokens(balance, elapsed_secs, rate_per_sec, cap)\n"
                "    # BUG: picks unhealthy backend and forgets to deduct cost\n"
                "    if not backends:\n"
                "        return {'backend': None, 'reason': 'no_backend', 'remaining': updated}\n"
                "    return {'backend': backends[0]['name'], 'remaining': updated}\n"
            ),
        },
        "reference_stage1": {
            "src/rate_gateway/tokens.py": (
                "def refill_tokens(balance, elapsed_secs, rate_per_sec, burst_cap):\n"
                "    if balance < 0 or elapsed_secs < 0 or rate_per_sec < 0 or burst_cap <= 0:\n"
                '        raise ValueError("invalid token parameters")\n'
                "    return min(burst_cap, balance + int(elapsed_secs * rate_per_sec))\n\n"
                "def consume_tokens(balance, cost):\n"
                "    if cost <= 0 or balance < 0:\n"
                '        raise ValueError("invalid consume request")\n'
                "    if cost > balance:\n"
                "        return False, balance\n"
                "    return True, balance - cost\n"
            ),
            "src/rate_gateway/policy.py": (
                "def effective_burst_cap(base_cap, tier, congested):\n"
                "    if base_cap <= 0:\n"
                '        raise ValueError("invalid base_cap")\n'
                "    if tier == 'enterprise' and not congested:\n"
                "        return base_cap * 2\n"
                "    return base_cap\n"
            ),
            "src/rate_gateway/router.py": (
                "from .policy import effective_burst_cap\n"
                "from .tokens import refill_tokens, consume_tokens\n\n"
                "def route_request(balance, elapsed_secs, rate_per_sec, base_cap, tier, cost, backends):\n"
                "    healthy = [b for b in backends if b.get('healthy') and b.get('queue_depth', 0) < b.get('max_queue', 1)]\n"
                "    congested = len(healthy) == 0\n"
                "    cap = effective_burst_cap(base_cap, tier, congested=congested)\n"
                "    updated = refill_tokens(balance, elapsed_secs, rate_per_sec, cap)\n"
                "    if not healthy:\n"
                "        return {'backend': None, 'reason': 'no_healthy_backend', 'remaining': updated}\n"
                "    allowed, remaining = consume_tokens(updated, cost)\n"
                "    if not allowed:\n"
                "        return {'backend': None, 'reason': 'rate_limited', 'remaining': updated}\n"
                "    return {'backend': healthy[0]['name'], 'remaining': remaining}\n"
            ),
        },
        "reference_stage2": {
            "src/rate_gateway/policy.py": (
                "def effective_burst_cap(base_cap, tier, congested):\n"
                "    if base_cap <= 0:\n"
                '        raise ValueError("invalid base_cap")\n'
                "    if tier == 'enterprise' and not congested:\n"
                "        return base_cap * 3\n"
                "    return base_cap\n"
            ),
        },
        "tests_stage1": {
            "tests/test_public.py": (
                "import unittest\n"
                "from rate_gateway import refill_tokens, consume_tokens, effective_burst_cap, route_request\n\n"
                "class TestRateGatewayPublic(unittest.TestCase):\n"
                "    def test_tokens_and_policy(self):\n"
                "        self.assertEqual(refill_tokens(8, 5, 2, 10), 10)\n"
                "        self.assertEqual(consume_tokens(5, 6), (False, 5))\n"
                "        self.assertEqual(effective_burst_cap(10, 'enterprise', False), 20)\n\n"
                "    def test_routing(self):\n"
                "        backends = [{'name': 'b1', 'healthy': False, 'queue_depth': 0, 'max_queue': 4}, {'name': 'b2', 'healthy': True, 'queue_depth': 1, 'max_queue': 4}]\n"
                "        res = route_request(5, 10, 2, 10, 'enterprise', 8, backends)\n"
                "        self.assertEqual(res, {'backend': 'b2', 'remaining': 12})\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from rate_gateway import effective_burst_cap, route_request\n\n"
                "class TestRateGatewayHidden(unittest.TestCase):\n"
                "    def test_congested_and_rate_limit(self):\n"
                "        self.assertEqual(effective_burst_cap(10, 'enterprise', True), 10)\n"
                "        res = route_request(1, 0, 1, 10, 'standard', 5, [{'name': 'b1', 'healthy': True, 'queue_depth': 0, 'max_queue': 2}])\n"
                "        self.assertEqual(res['reason'], 'rate_limited')\n"
                "        self.assertIsNone(res['backend'])\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
        "tests_stage2": {
            "tests/test_public.py": (
                "import unittest\n"
                "from rate_gateway import effective_burst_cap, route_request\n\n"
                "class TestRateGatewayStage2Public(unittest.TestCase):\n"
                "    def test_enterprise_3x_burst(self):\n"
                "        self.assertEqual(effective_burst_cap(10, 'enterprise', False), 30)\n"
                "        res = route_request(10, 10, 2, 10, 'enterprise', 5, [{'name': 'b1', 'healthy': True, 'queue_depth': 0, 'max_queue': 2}])\n"
                "        self.assertEqual(res, {'backend': 'b1', 'remaining': 25})\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from rate_gateway import effective_burst_cap\n\n"
                "class TestRateGatewayStage2Hidden(unittest.TestCase):\n"
                "    def test_standard_and_congested_unchanged(self):\n"
                "        self.assertEqual(effective_burst_cap(10, 'standard', False), 10)\n"
                "        self.assertEqual(effective_burst_cap(10, 'enterprise', True), 10)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
    },
    "invoice_engine": {
        "package": "invoice_engine",
        "summary": "Regional half-up tax calculator, capped stacked discounts, and invoice totals.",
        "editable_files": [
            "src/invoice_engine/tax.py",
            "src/invoice_engine/discounts.py",
            "src/invoice_engine/totals.py",
        ],
        "stage1_spec": (
            "1) tax.py: compute_tax_cents(net_cents, rate_bps) rounds half-up: (net_cents * rate_bps + 5000) // 10000.\n"
            "2) discounts.py: apply_stacked_discounts(gross_cents, pct_list, max_discount_bps=5000) applies each pct sequentially (flooring each step), caps total discount at (gross_cents * max_discount_bps) // 10000.\n"
            "3) totals.py: invoice_breakdown computes net via apply_stacked_discounts, then tax via compute_tax_cents, returning {'gross_cents', 'discount_cents', 'net_cents', 'tax_cents', 'total_cents'}."
        ),
        "stage2_spec": (
            "Requirement revision (tax only): compute_tax_cents adds optional tax_exempt=False parameter and returns 0 when tax_exempt is True, while keeping half-up rounding otherwise. discounts.py and totals.py remain untouched."
        ),
        "stage2_affected_files": ["src/invoice_engine/tax.py"],
        "broken_files": {
            "src/invoice_engine/__init__.py": (
                "from .tax import compute_tax_cents\n"
                "from .discounts import apply_stacked_discounts\n"
                "from .totals import invoice_breakdown\n"
            ),
            "src/invoice_engine/tax.py": (
                "def compute_tax_cents(net_cents, rate_bps, tax_exempt=False):\n"
                "    if net_cents < 0 or rate_bps < 0 or rate_bps > 10000:\n"
                '        raise ValueError("invalid tax input")\n'
                "    # BUG: floors instead of half-up rounding\n"
                "    return (net_cents * rate_bps) // 10000\n"
            ),
            "src/invoice_engine/discounts.py": (
                "def apply_stacked_discounts(gross_cents, pct_list, max_discount_bps=5000):\n"
                "    if gross_cents < 0 or max_discount_bps < 0 or max_discount_bps > 10000:\n"
                '        raise ValueError("invalid discount input")\n'
                "    # BUG: sums percentages instead of sequential application and lacks cap\n"
                "    total_pct = sum(pct_list)\n"
                "    return max(0, gross_cents - (gross_cents * total_pct) // 100)\n"
            ),
            "src/invoice_engine/totals.py": (
                "from .discounts import apply_stacked_discounts\n"
                "from .tax import compute_tax_cents\n\n"
                "def invoice_breakdown(gross_cents, pct_list, rate_bps, max_discount_bps=5000):\n"
                "    # BUG: calculates tax on gross_cents instead of net_cents\n"
                "    net = apply_stacked_discounts(gross_cents, pct_list, max_discount_bps=max_discount_bps)\n"
                "    tax = compute_tax_cents(gross_cents, rate_bps)\n"
                "    return {'gross_cents': gross_cents, 'discount_cents': gross_cents - net, 'net_cents': net, 'tax_cents': tax, 'total_cents': net + tax}\n"
            ),
        },
        "reference_stage1": {
            "src/invoice_engine/tax.py": (
                "def compute_tax_cents(net_cents, rate_bps, tax_exempt=False):\n"
                "    if net_cents < 0 or rate_bps < 0 or rate_bps > 10000:\n"
                '        raise ValueError("invalid tax input")\n'
                "    return (net_cents * rate_bps + 5000) // 10000\n"
            ),
            "src/invoice_engine/discounts.py": (
                "def apply_stacked_discounts(gross_cents, pct_list, max_discount_bps=5000):\n"
                "    if gross_cents < 0 or max_discount_bps < 0 or max_discount_bps > 10000:\n"
                '        raise ValueError("invalid discount input")\n'
                "    current = gross_cents\n"
                "    for pct in pct_list:\n"
                "        if pct < 0 or pct > 100:\n"
                '            raise ValueError("invalid pct")\n'
                "        current = (current * (100 - pct)) // 100\n"
                "    max_off = (gross_cents * max_discount_bps) // 10000\n"
                "    floor_net = gross_cents - max_off\n"
                "    return max(floor_net, current)\n"
            ),
            "src/invoice_engine/totals.py": (
                "from .discounts import apply_stacked_discounts\n"
                "from .tax import compute_tax_cents\n\n"
                "def invoice_breakdown(gross_cents, pct_list, rate_bps, max_discount_bps=5000):\n"
                "    net = apply_stacked_discounts(gross_cents, pct_list, max_discount_bps=max_discount_bps)\n"
                "    tax = compute_tax_cents(net, rate_bps)\n"
                "    return {\n"
                "        'gross_cents': gross_cents,\n"
                "        'discount_cents': gross_cents - net,\n"
                "        'net_cents': net,\n"
                "        'tax_cents': tax,\n"
                "        'total_cents': net + tax,\n"
                "    }\n"
            ),
        },
        "reference_stage2": {
            "src/invoice_engine/tax.py": (
                "def compute_tax_cents(net_cents, rate_bps, tax_exempt=False):\n"
                "    if net_cents < 0 or rate_bps < 0 or rate_bps > 10000:\n"
                '        raise ValueError("invalid tax input")\n'
                "    if tax_exempt:\n"
                "        return 0\n"
                "    return (net_cents * rate_bps + 5000) // 10000\n"
            ),
        },
        "tests_stage1": {
            "tests/test_public.py": (
                "import unittest\n"
                "from invoice_engine import compute_tax_cents, apply_stacked_discounts, invoice_breakdown\n\n"
                "class TestInvoicePublic(unittest.TestCase):\n"
                "    def test_tax_and_discounts(self):\n"
                "        # 105 * 500 bps = 52500 -> +5000 // 10000 = 5 (rounds half-up from 5.25 -> 5; check 110 * 500 = 55000 -> 6)\n"
                "        self.assertEqual(compute_tax_cents(110, 500), 6)\n"
                "        # 1000 with 20% then 10% = 800 -> 720\n"
                "        self.assertEqual(apply_stacked_discounts(1000, [20, 10]), 720)\n\n"
                "    def test_breakdown(self):\n"
                "        out = invoice_breakdown(1000, [20, 10], 825)\n"
                "        # net=720, tax = (720*825 + 5000)//10000 = 59\n"
                "        self.assertEqual(out, {'gross_cents': 1000, 'discount_cents': 280, 'net_cents': 720, 'tax_cents': 59, 'total_cents': 779})\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from invoice_engine import apply_stacked_discounts, compute_tax_cents\n\n"
                "class TestInvoiceHidden(unittest.TestCase):\n"
                "    def test_discount_cap_and_rounding_edge(self):\n"
                "        self.assertEqual(apply_stacked_discounts(1000, [40, 40], max_discount_bps=5000), 500)\n"
                "        self.assertEqual(compute_tax_cents(100, 550), 6)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
        "tests_stage2": {
            "tests/test_public.py": (
                "import unittest\n"
                "from invoice_engine import compute_tax_cents, invoice_breakdown\n\n"
                "class TestInvoiceStage2Public(unittest.TestCase):\n"
                "    def test_tax_exempt_option(self):\n"
                "        self.assertEqual(compute_tax_cents(1000, 825, tax_exempt=True), 0)\n"
                "        self.assertEqual(compute_tax_cents(110, 500, tax_exempt=False), 6)\n"
                "        out = invoice_breakdown(1000, [20, 10], 825)\n"
                "        self.assertEqual(out['total_cents'], 779)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
            "tests/test_hidden.py": (
                "import unittest\n"
                "from invoice_engine import compute_tax_cents\n\n"
                "class TestInvoiceStage2Hidden(unittest.TestCase):\n"
                "    def test_exempt_zero_rate(self):\n"
                "        self.assertEqual(compute_tax_cents(99999, 1000, tax_exempt=True), 0)\n\n"
                "if __name__ == '__main__':\n"
                "    unittest.main()\n"
            ),
        },
    },
}


def find_aios_worker_binary() -> Optional[Path]:
    env_bin = os.environ.get("AIOS_WORKER_BINARY", "").strip()
    if env_bin:
        p = Path(env_bin)
        if p.is_file() and os.access(p, os.X_OK):
            return p
    local_bins = [
        p
        for p in (
            REPO_ROOT / "rust" / "target" / "debug" / "aios-worker",
            REPO_ROOT / "rust" / "target" / "release" / "aios-worker",
        )
        if p.is_file() and os.access(p, os.X_OK)
    ]
    if local_bins:
        return max(local_bins, key=lambda p: p.stat().st_mtime)
    for cand in (
        Path("/var/tmp/nn-bcae/v3-final-build/aios-worker"),
        Path("/var/tmp/nn-bcae/final-build/aios-worker"),
    ):
        if cand.is_file() and os.access(cand, os.X_OK):
            return cand
    return None


def materialize_repo(repo_name: str, dest_dir: Path, stage: int = 1) -> Path:
    if repo_name not in REPOS:
        raise ValueError(f"Unknown repository '{repo_name}'")
    spec = REPOS[repo_name]
    repo_dir = dest_dir / repo_name
    if repo_dir.exists():
        shutil.rmtree(repo_dir)
    repo_dir.mkdir(parents=True, exist_ok=True)
    pkg = spec["package"]
    (repo_dir / "pyproject.toml").write_text(
        f'[project]\nname = "{pkg}"\nversion = "0.1.0"\n',
        encoding="utf-8",
    )
    src_files = dict(spec["broken_files"])
    if stage >= 2:
        # In stage 2 incremental revision, Stage 1 fixes serve as the starting baseline.
        src_files.update(spec["reference_stage1"])
    for rel, content in src_files.items():
        target = repo_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    tests = spec["tests_stage2"] if stage >= 2 else spec["tests_stage1"]
    for rel, content in tests.items():
        target = repo_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return repo_dir


def read_repo_snapshot(repo_dir: Path, repo_name: str) -> Dict[str, Any]:
    spec = REPOS[repo_name]
    files: Dict[str, str] = {}
    file_hashes: Dict[str, str] = {}
    for rel in spec["editable_files"]:
        text = (repo_dir / rel).read_text(encoding="utf-8")
        files[rel] = text
        file_hashes[rel] = _sha256_bytes(text.encode("utf-8"))
    tests: Dict[str, str] = {}
    for rel in ("tests/test_public.py", "tests/test_hidden.py"):
        tests[rel] = (repo_dir / rel).read_text(encoding="utf-8")
    return {
        "repo": repo_name,
        "package": spec["package"],
        "summary": spec["summary"],
        "editable_files": list(spec["editable_files"]),
        "files": files,
        "file_hashes": file_hashes,
        "tests": tests,
        "source_sha256": compute_tree_sha256(files),
    }


def _safe_rel_path(repo_name: str, candidate: str) -> str:
    spec = REPOS[repo_name]
    norm = candidate.replace("\\", "/").lstrip("./")
    if norm in spec["editable_files"]:
        return norm
    pkg = spec["package"]
    prefixed = f"src/{pkg}/{norm}"
    if prefixed in spec["editable_files"]:
        return prefixed
    raise ValueError(f"Path '{candidate}' is outside editable files for {repo_name}")


def _validate_python_module(path: str, code: str) -> str:
    if not isinstance(code, str) or not code.strip():
        raise ValueError(f"Empty module code for {path}")
    if len(code.encode("utf-8")) > 65_536:
        raise ValueError(f"Module code exceeds 64 KiB for {path}")
    clean = code.rstrip() + "\n"
    ast.parse(clean, filename=path)
    return clean


def apply_module_updates(
    repo_dir: Path,
    repo_name: str,
    updates: Dict[str, str],
    baseline_files: Dict[str, str],
) -> Tuple[Dict[str, str], Dict[str, str], str]:
    written_files: Dict[str, str] = dict(baseline_files)
    diffs: List[str] = []
    for raw_path, code in updates.items():
        rel = _safe_rel_path(repo_name, raw_path)
        clean = _validate_python_module(rel, code)
        target = repo_dir / rel
        target.write_text(clean, encoding="utf-8")
        written_files[rel] = clean
    all_files = {}
    all_hashes = {}
    for rel in REPOS[repo_name]["editable_files"]:
        text = (repo_dir / rel).read_text(encoding="utf-8")
        all_files[rel] = text
        all_hashes[rel] = _sha256_bytes(text.encode("utf-8"))
        before = baseline_files.get(rel, "").splitlines(keepends=True)
        after = text.splitlines(keepends=True)
        diff = "".join(difflib.unified_diff(before, after, fromfile=f"a/{rel}", tofile=f"b/{rel}"))
        if diff:
            diffs.append(diff)
    return all_files, all_hashes, "\n".join(diffs)


def apply_valid_module_updates(
    repo_dir: Path,
    repo_name: str,
    updates: Dict[str, str],
    baseline_files: Dict[str, str],
) -> Tuple[Dict[str, str], Dict[str, str], str, List[str]]:
    """Validates and applies each candidate module individually, returning syntax/validation errors instead of raising."""
    valid_updates: Dict[str, str] = {}
    syntax_errors: List[str] = []
    for raw_path, code in updates.items():
        try:
            rel = _safe_rel_path(repo_name, raw_path)
            clean = _validate_python_module(rel, code)
            valid_updates[rel] = clean
        except (SyntaxError, ValueError) as exc:
            syntax_errors.append(f"{raw_path}: {exc}")
    all_files, all_hashes, diff_text = apply_module_updates(repo_dir, repo_name, valid_updates, baseline_files)
    return all_files, all_hashes, diff_text, syntax_errors


def _run_suite_file(
    repo_dir: Path,
    test_rel: str,
    timeout_secs: float = 10.0,
    worker_binary: Optional[Path] = None,
) -> Dict[str, Any]:
    wb = (worker_binary or find_aios_worker_binary())
    used_sandbox_exec = False
    if wb is not None:
        wb = Path(wb).resolve()
        cmd = [str(wb), "--sandbox-exec", str(repo_dir), sys.executable, "-B", "-m", "unittest", test_rel, "-v"]
        used_sandbox_exec = True
        env = None
    else:
        env = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "LANG": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONPATH": str(repo_dir / "src"),
        }
        cmd = [sys.executable, "-B", "-m", "unittest", test_rel, "-v"]

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(repo_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_secs,
            check=False,
        )
        combined = f"{proc.stdout}\n{proc.stderr}".strip()
        m = re.search(r"Ran\s+(\d+)\s+test", combined)
        tests_run = int(m.group(1)) if m else 0
        success = proc.returncode == 0 and tests_run > 0
        return {
            "suite": test_rel,
            "success": success,
            "returncode": proc.returncode,
            "tests_run": tests_run,
            "sandbox_backend": "aios_worker_sandbox_exec" if used_sandbox_exec else "python_isolated_env",
            "output_tail": combined[-2000:],
            "timed_out": False,
        }
    except subprocess.TimeoutExpired as exc:
        return {
            "suite": test_rel,
            "success": False,
            "returncode": -1,
            "tests_run": 0,
            "sandbox_backend": "aios_worker_sandbox_exec" if used_sandbox_exec else "python_isolated_env",
            "output_tail": f"Timed out after {timeout_secs}s: {exc}",
            "timed_out": True,
        }


def run_repo_tests_sandboxed(
    repo_dir: Path,
    timeout_secs: float = 10.0,
    worker_binary: Optional[Path] = None,
) -> Dict[str, Any]:
    wb = worker_binary or find_aios_worker_binary()
    pub = _run_suite_file(repo_dir, "tests/test_public.py", timeout_secs=timeout_secs, worker_binary=wb)
    hid = _run_suite_file(repo_dir, "tests/test_hidden.py", timeout_secs=timeout_secs, worker_binary=wb)
    return {
        "success": bool(pub["success"] and hid["success"]),
        "public": pub,
        "heldout": hid,
        "sandbox_backend": pub["sandbox_backend"],
    }


def package_verified_zip(
    repo_dir: Path,
    repo_name: str,
    workflow_id: str,
    unified_diff: str,
    test_report: Dict[str, Any],
    out_zip_path: Path,
    worker_binary: Optional[Path] = None,
) -> Dict[str, Any]:
    out_zip_path.parent.mkdir(parents=True, exist_ok=True)
    snap = read_repo_snapshot(repo_dir, repo_name)
    files_map = snap["files"]
    source_sha = snap["source_sha256"]
    log_bytes = json.dumps(test_report, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    diff_bytes = unified_diff.encode("utf-8")

    entries: Dict[str, bytes] = {}
    entries["pyproject.toml"] = (repo_dir / "pyproject.toml").read_bytes()
    init_rel = f"src/{REPOS[repo_name]['package']}/__init__.py"
    entries[init_rel] = (repo_dir / init_rel).read_bytes()
    for rel in sorted(files_map):
        entries[rel] = files_map[rel].encode("utf-8")
    for rel, content in sorted(snap["tests"].items()):
        entries[rel] = content.encode("utf-8")
    entries["patch.diff"] = diff_bytes
    entries["test_verification_log.json"] = log_bytes

    sums_lines = [f"{_sha256_bytes(entries[k])}  {k}" for k in sorted(entries)]
    sums_lines.append(f"{source_sha}  __SOURCE_TREE_SHA256__")
    entries["SHA256SUMS.txt"] = ("\n".join(sums_lines) + "\n").encode("utf-8")

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for arcname in sorted(entries):
            zi = zipfile.ZipInfo(arcname, date_time=(2026, 1, 1, 0, 0, 0))
            zf.writestr(zi, entries[arcname])
    zip_bytes = buf.getvalue()
    tmp_path = out_zip_path.with_suffix(".zip.tmp")
    tmp_path.write_bytes(zip_bytes)
    tmp_path.replace(out_zip_path)
    zip_sha = _sha256_bytes(zip_bytes)

    # Independent unpack + sandboxed test re-verification from the exact archive bytes.
    with tempfile.TemporaryDirectory(prefix="aios_zip_verify_") as tmpdir:
        verify_root = Path(tmpdir)
        with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
            for member in zf.infolist():
                if member.filename.startswith("/") or ".." in Path(member.filename).parts:
                    raise ValueError(f"Unsafe ZIP member path: {member.filename}")
                zf.extract(member, verify_root)
        retest = run_repo_tests_sandboxed(verify_root, timeout_secs=10.0, worker_binary=worker_binary)

    return {
        "workflow_id": workflow_id,
        "repo": repo_name,
        "zip_path": str(out_zip_path),
        "zip_sha256": zip_sha,
        "zip_bytes": len(zip_bytes),
        "source_tree_sha256": source_sha,
        "zip_retest_passed": bool(retest["success"]),
        "zip_retest": retest,
    }
