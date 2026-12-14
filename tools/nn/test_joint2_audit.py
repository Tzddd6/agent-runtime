"""Read-only contracts for the held-out eight-policy comparison."""
from collections import Counter
from itertools import permutations
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import joint2_audit as audit


class Joint2AuditTest(unittest.TestCase):
    def test_position_and_neighbour_balance(self):
        policies = audit.ALL_POL
        orders = [[policies[(i+b) % len(policies)] for i in audit.ALL_ORDER]
                  for b in audit.ALL_MEASURE]
        self.assertEqual(len(orders), 8)
        for column in zip(*orders):
            self.assertCountEqual(column, policies)
        neighbours = [pair for row in orders for pair in zip(row, row[1:])]
        self.assertCountEqual(neighbours, permutations(policies, 2))

    def test_reserved_seeds_rejected_before_reading_receipts(self):
        for base in (138100, 249300, 362100, 999910):
            with self.assertRaisesRegex(ValueError, 'seed range'):
                audit.analyze(Path('unused'), base, all_policies=True)

    def test_cost_keeps_late_calls_and_separates_preparation(self):
        row = dict(spent=4, components=1, outcomes=Counter(valid=1, late=1, budget=22))
        budget = dict(agent='order_service_patcher_agent', model_calls_used=5,
                      global_model_calls=dict(limit=1000, used=5), max_tokens=200_000,
                      input_tokens_used=600, output_tokens_used=450, tokens_used=1050,
                      global_output_tokens=dict(limit=1_000_000, used=1050))
        meta = {k: dict(cpu_stat=dict(usage_usec=t))
                for k, t in zip(('before', 'after', 'post'), (10, 5000, 6000))}
        meta['budget'] = budget
        audit.account(row, meta)
        self.assertEqual((row['spent_with_prep'], row['tokens'], row['late_calls']), (5, 840, 3))
        self.assertEqual(row['cpu_through_post_ms'], 6)
        budget['tokens_used'] -= 210
        with self.assertRaisesRegex(ValueError, 'fixture settlement'):
            audit.account(row, meta)

    def test_rates_are_ratios_of_totals(self):
        row = dict(by_block=dict(valid=[1, 4], spent=[1, 8], cpu_ms=[2000, 3000],
                                 elapsed_ms=[2500, 1500]))
        draws = [[0, 1], [1, 1]]
        out = audit.rate_draws({'joint2': row}, draws, audit.ALL_RATES)['joint2']
        self.assertEqual(out['valid_per_cpu_second'], [1, 4/3])
        self.assertEqual(out['valid_per_100_calls'], [500/9, 50])
        self.assertEqual(out['valid_per_second'], [1.25, 8/3])

    def test_reselects_reference_within_each_paired_draw(self):
        key = 'valid_per_100_calls'
        table = {p: {key: v} for p, v in [('joint2', 75), ('joint', 70), ('fewest', 60)]}
        samples = {p: {key: pair * 5000} for p, pair in
                   [('joint2', [75, 75]), ('joint', [50, 90]), ('fewest', [80, 40])]}
        out = audit.strongest(table, samples, [key])[key]
        self.assertEqual(out['policies'], ['joint'])
        self.assertEqual(out['delta'], 5)
        self.assertEqual(out['ci95'], [-15, -5])

    def test_measurement_count_and_legacy_default(self):
        values = list(range(8))
        with self.assertRaisesRegex(ValueError, 'missing seed'):
            audit.receipts.paired(values, values)
        pair = audit.receipts.paired(values, values, audit.ALL_MEASURE)
        self.assertEqual((pair['ties'], pair['ci95']), (8, [0, 0]))
        with self.assertRaisesRegex(ValueError, 'missing seed'):
            audit.receipts.paired(values + [0], values, audit.ALL_MEASURE)


if __name__ == '__main__':
    unittest.main()
