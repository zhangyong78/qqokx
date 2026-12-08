import unittest
from decimal import Decimal

from okx_quant.debt_reminder import build_debt_reminder_rows, next_debt_check_delay_ms


class DebtReminderTests(unittest.TestCase):
    def test_busy_worker_retries_skipped_check_without_changing_normal_cadence(self):
        self.assertEqual(next_debt_check_delay_ms(True), 5000)
        self.assertEqual(next_debt_check_delay_ms(False), 1800000)

    def test_liquid_funding_balance_meets_threshold_and_earn_is_excluded(self):
        rows = build_debt_reminder_rows(
            [{"ccy": "SOL", "liab": "2"}],
            [{"ccy": "SOL", "availBal": "0.5"}],
            {"SOL": Decimal("100")},
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].funding_value_usdt, Decimal("50.0"))
        self.assertTrue(rows[0].alertable)
        self.assertIsNone(rows[0].earn_available)

    def test_missing_liability_or_funding_is_unknown_not_zero(self):
        missing_liability = build_debt_reminder_rows(
            [{"ccy": "SOL"}], [{"ccy": "SOL", "availBal": "1"}], {"SOL": Decimal("100")}
        )[0]
        missing_funding = build_debt_reminder_rows(
            [{"ccy": "SOL", "liab": "1"}], [{"ccy": "SOL"}], {"SOL": Decimal("100")}
        )[0]
        self.assertIsNone(missing_liability.liability)
        self.assertFalse(missing_liability.alertable)
        self.assertIsNone(missing_funding.funding_value_usdt)
        self.assertFalse(missing_funding.alertable)

    def test_any_positive_same_currency_funding_balance_alerts_without_value_threshold(self):
        row = build_debt_reminder_rows(
            [{"ccy": "SOL", "liab": "5"}],
            [{"ccy": "SOL", "availBal": "0.000001"}],
            {},
        )[0]
        self.assertTrue(row.alertable)
        self.assertIsNone(row.funding_value_usdt)

        no_balance = build_debt_reminder_rows(
            [{"ccy": "SOL", "liab": "5"}],
            [{"ccy": "SOL", "availBal": "0"}],
            {},
        )[0]
        self.assertFalse(no_balance.alertable)


if __name__ == "__main__":
    unittest.main()
