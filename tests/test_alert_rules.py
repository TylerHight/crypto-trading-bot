import unittest

from alert_rules import evaluate_hold


class AlertRuleTests(unittest.TestCase):
    def bars(self):
        return [{'start': 600 + 60 * i, 'low': '100.01', 'count': 3} for i in range(15)]

    def test_hold_uses_only_closed_candles(self):
        candles = self.bars() + [{'start': 1500, 'low': '1', 'count': 1}]
        self.assertEqual(evaluate_hold(candles, '100', 15, 1520)['status'], 'held')

    def test_touch_or_drop_resets_hold(self):
        candles = self.bars()
        candles[5]['low'] = '100'
        self.assertEqual(evaluate_hold(candles, '100', 15, 1501)['status'], 'not_held')

    def test_missing_and_zero_trade_intervals_are_not_confirmation(self):
        candles = self.bars()
        self.assertEqual(evaluate_hold(candles[1:], '100', 15, 1501)['reason'], 'missing_candles')
        candles[2]['count'] = 0
        self.assertEqual(evaluate_hold(candles, '100', 15, 1501)['reason'], 'no_trades')

    def test_rejects_duplicate_candles_and_bad_threshold(self):
        with self.assertRaises(ValueError): evaluate_hold(self.bars() + [self.bars()[0]], '100', 15, 1501)
        with self.assertRaises(ValueError): evaluate_hold(self.bars(), 'NaN', 15, 1501)


if __name__ == '__main__': unittest.main()
