from datetime import datetime, timezone
from typing import Union


def window_start_utc(event_time: Union[str, datetime]) -> str:
    """Converts a timezone-aware ISO-8601 timestamp to UTC and floors it to a 1-minute window.

    Output format: YYYY-MM-DDTHH:MM:00Z

    Raises:
        ValueError: If event_time is naive (lacks timezone) or malformed.
    """
    # TODO: Học viên hoàn thiện logic cắt cửa sổ thời gian 1 phút chuẩn UTC:
    # 1. Parse chuỗi ISO-8601 sang datetime
    # 2. Bắt buộc kiểm tra múi giờ (từ chối timezone-naive)
    # 3. Chuyển sang UTC và làm tròn giây/microgiây về 0
    # 4. Trả về định dạng %Y-%m-%dT%H:%M:00Z
    if isinstance(event_time, str):
        event_time = event_time.replace("Z", "+00:00")
        event_time = datetime.fromisoformat(event_time)
    if event_time.tzinfo is None:
         raise ValueError("event_time must not be naive")
    event_time = event_time.astimezone(timezone.utc)
    window_start = event_time.replace(
         second=0,
         microsecond=0
    )
    return window_start.strftime("%Y-%m-%dT%H:%M:00Z")
