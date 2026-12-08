from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable


def next_debt_check_delay_ms(worker_was_busy: bool) -> int:
    """Retry a skipped due check shortly; otherwise retain the 30m cadence."""
    return 5000 if worker_was_busy else 1800000


@dataclass(frozen=True)
class DebtReminderRow:
    currency: str
    liability: Decimal | None
    funding_available: Decimal | None
    funding_value_usdt: Decimal | None
    earn_available: Decimal | None = None
    earn_value_usdt: Decimal | None = None
    earn_status: str = "未知"

    @property
    def alertable(self) -> bool:
        return (
            self.liability is not None
            and self.liability > 0
            and self.funding_available is not None
            and self.funding_available > 0
        )


def _decimal(value: Any) -> Decimal | None:
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, TypeError, ValueError):
        return None


def build_debt_reminder_rows(
    trading_details: Iterable[dict[str, Any]],
    funding_details: Iterable[dict[str, Any]],
    usdt_prices: dict[str, Decimal],
) -> list[DebtReminderRow]:
    """Match same-currency trading liabilities to available funding balances.

    Earn is excluded. Only a positive available balance in the Funding account
    qualifies; no USDT valuation threshold is applied.
    """
    debts: dict[str, Decimal | None] = {}
    for item in trading_details:
        ccy = str(item.get("ccy", "")).strip().upper()
        if not ccy:
            continue
        raw_liability = item.get("liab", item.get("uplLiab"))
        liability = _decimal(raw_liability) if raw_liability not in (None, "") else None
        if liability is None:
            debts[ccy] = None
        elif ccy not in debts:
            debts[ccy] = liability
        elif debts[ccy] is not None:
            debts[ccy] = debts[ccy] + liability
    funding: dict[str, Decimal | None] = {}
    for item in funding_details:
        ccy = str(item.get("ccy", "")).strip().upper()
        if ccy:
            # OKX Funding balance rows expose availBal.
            raw_available = item.get("availBal")
            available = _decimal(raw_available) if raw_available not in (None, "") else None
            if ccy not in funding and available is not None:
                funding[ccy] = max(Decimal("0"), available)
            elif available is None:
                funding[ccy] = None
            elif funding.get(ccy) is not None:
                funding[ccy] = (funding.get(ccy) or Decimal("0")) + max(Decimal("0"), available)
    rows: list[DebtReminderRow] = []
    for ccy, liability in sorted(debts.items()):
        qty = funding.get(ccy, Decimal("0"))
        price = Decimal("1") if ccy == "USDT" else usdt_prices.get(ccy)
        value = qty * price if qty is not None and price is not None else None
        rows.append(DebtReminderRow(ccy, liability, qty, value, earn_status="未检测：当前仅检查资金账户"))
    return rows
