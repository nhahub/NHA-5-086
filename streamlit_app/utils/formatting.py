"""Formatting helpers for currency, counts, percentages, and timestamps."""

from __future__ import annotations

from datetime import date, datetime
import math
from typing import Any


def format_currency(value: Any, decimals: int = 2, compact: bool = False) -> str:
    """Format a numeric value as USD currency."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "—"
    num = float(value)
    if compact:
        abs_num = abs(num)
        sign = "-" if num < 0 else ""
        if abs_num >= 1_000_000_000:
            return f"{sign}${abs_num / 1_000_000_000:.2f}B"
        if abs_num >= 1_000_000:
            return f"{sign}${abs_num / 1_000_000:.2f}M"
        if abs_num >= 10_000:
            return f"{sign}${abs_num / 1_000:.1f}K"
    return f"${num:,.{decimals}f}"


def format_number(value: Any, decimals: int = 0, compact: bool = False) -> str:
    """Format an integer or float with thousands separators."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "—"
    num = float(value)
    if compact:
        abs_num = abs(num)
        sign = "-" if num < 0 else ""
        if abs_num >= 1_000_000:
            return f"{sign}{abs_num / 1_000_000:.2f}M"
        if abs_num >= 10_000:
            return f"{sign}{abs_num / 1_000:.1f}K"
    if decimals == 0:
        return f"{int(round(num)):,}"
    return f"{num:,.{decimals}f}"


def format_percent(value: Any, decimals: int = 2, is_ratio: bool = False) -> str:
    """Format a percentage value (or 0-1 ratio when is_ratio=True)."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "—"
    num = float(value) * (100.0 if is_ratio else 1.0)
    return f"{num:.{decimals}f}%"


def format_date(value: Any) -> str:
    """Format a date/datetime cleanly."""
    if value is None:
        return "—"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    return str(value)
