"""Pure offline planning of NIFTY 50 TRI history request windows.

Calendar-day arithmetic for callers of the current Nifty Indices TRI form
route. Nothing here performs network, storage, CLI or publication work, and
no claim is made about market sessions or about any range limit of the
remote route: ``window_days`` is a conservative caller-chosen client bound,
never a provider constraint.
"""

from datetime import date, timedelta

WINDOW_DAYS_MIN = 1
WINDOW_DAYS_MAX = 31
WINDOW_COUNT_LIMIT = 1024


def plan_nifty_tri_windows(
    start: date, end: date, *, window_days: int = 31
) -> tuple[tuple[date, date], ...]:
    """Split the inclusive ``[start, end]`` range into exact request windows.

    Returns an ordered tuple of inclusive ``(start, end)`` date pairs tiling
    ``[start, end]`` with no gaps or overlaps. Every window except the last
    spans exactly ``window_days`` calendar days; a shorter final remainder
    window — even a single day — is retained as its own interval instead of
    being merged or dropped. Planning is deterministic: identical arguments
    always produce the identical tuple.

    Raises ``ValueError`` with stable ``NIFTY_TRI_*`` messages, checked in
    this fixed order: ``NIFTY_TRI_START_INVALID`` or ``NIFTY_TRI_END_INVALID``
    when an argument is not exactly a ``datetime.date`` (so
    ``datetime.datetime`` is rejected); ``NIFTY_TRI_RANGE_INVERTED`` when
    ``start`` is after ``end``; ``NIFTY_TRI_WINDOW_DAYS_INVALID`` when
    ``window_days`` is not an ``int`` (so ``bool`` is rejected);
    ``NIFTY_TRI_WINDOW_DAYS_RANGE`` when ``window_days`` is outside 1..31;
    and ``NIFTY_TRI_WINDOW_COUNT_LIMIT``, computed arithmetically before any
    result is allocated, when the range needs more than 1024 windows.
    """
    if type(start) is not date:
        raise ValueError("NIFTY_TRI_START_INVALID: start must be a datetime.date")
    if type(end) is not date:
        raise ValueError("NIFTY_TRI_END_INVALID: end must be a datetime.date")
    if start > end:
        raise ValueError("NIFTY_TRI_RANGE_INVERTED: start must not be after end")
    if type(window_days) is not int:
        raise ValueError("NIFTY_TRI_WINDOW_DAYS_INVALID: window_days must be an int")
    if not WINDOW_DAYS_MIN <= window_days <= WINDOW_DAYS_MAX:
        raise ValueError("NIFTY_TRI_WINDOW_DAYS_RANGE: window_days must be within 1..31")
    total_days = (end - start).days + 1
    window_count = (total_days + window_days - 1) // window_days
    if window_count > WINDOW_COUNT_LIMIT:
        raise ValueError("NIFTY_TRI_WINDOW_COUNT_LIMIT: range needs more than 1024 windows")
    windows: list[tuple[date, date]] = []
    for index in range(window_count):
        window_start = start + timedelta(days=index * window_days)
        window_end = (
            end if index == window_count - 1 else window_start + timedelta(days=window_days - 1)
        )
        windows.append((window_start, window_end))
    return tuple(windows)
