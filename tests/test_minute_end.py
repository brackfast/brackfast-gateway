"""IB slows down intraday requests ending within a minute (2026-12-15): their end goes on to the whole minute."""
from datetime import datetime, timedelta, timezone

from brackfast_gateway.ibkrio.market_data import minute_end

OPEN = datetime(2026, 12, 14, 14, 30, tzinfo=timezone.utc)
SPAN = timedelta(hours=5, minutes=30)


def test_an_end_within_a_minute_goes_on_to_the_whole_minute():
	assert minute_end(OPEN - timedelta(seconds=1), SPAN, "30 mins") == (OPEN, SPAN + timedelta(seconds=1))
	assert minute_end(OPEN + timedelta(minutes=29, seconds=59), timedelta(hours=6), "1 hour")[0] == OPEN + timedelta(minutes=30)


def test_whole_minutes_daily_bars_seconds_bars_and_now_stay():
	assert minute_end(OPEN, SPAN, "30 mins") == (OPEN, SPAN)
	assert minute_end(OPEN - timedelta(seconds=1), SPAN, "1 day") == (OPEN - timedelta(seconds=1), SPAN)
	assert minute_end(OPEN - timedelta(seconds=1), SPAN, "5 secs") == (OPEN - timedelta(seconds=1), SPAN)
	assert minute_end(None, SPAN, "1 min") == (None, SPAN)
	soon = datetime.now(timezone.utc).replace(second=30) + timedelta(minutes=5)
	assert minute_end(soon, SPAN, "1 min") == (soon, SPAN)     # (not into the future)
