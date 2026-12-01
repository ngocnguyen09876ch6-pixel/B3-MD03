from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import sqlite3
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 5000;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    event_time_utc TEXT NOT NULL,
    window_start_utc TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    created_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS minute_metrics (
    window_start_utc TEXT PRIMARY KEY,
    order_count INTEGER NOT NULL DEFAULT 0,
    created_order_value_vnd INTEGER NOT NULL DEFAULT 0,
    product_view_count INTEGER NOT NULL DEFAULT 0,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS customer_minute_activity (
    window_start_utc TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    first_seen_utc TEXT NOT NULL,
    PRIMARY KEY (window_start_utc, customer_id)
);

CREATE TABLE IF NOT EXISTS rejected_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL,
    kafka_key TEXT,
    reason TEXT NOT NULL,
    raw_payload_base64 TEXT,
    rejected_at_utc TEXT NOT NULL,
    UNIQUE (topic, kafka_partition, kafka_offset)
);

CREATE VIEW IF NOT EXISTS dashboard_minute AS
SELECT
    m.window_start_utc,
    m.order_count,
    m.created_order_value_vnd,
    m.product_view_count,
    COALESCE(c.active_customers, 0) AS active_customers,
    m.updated_at_utc
FROM minute_metrics m
LEFT JOIN (
    SELECT window_start_utc, COUNT(DISTINCT customer_id) AS active_customers
    FROM customer_minute_activity
    GROUP BY window_start_utc
) c ON m.window_start_utc = c.window_start_utc
ORDER BY m.window_start_utc DESC;
"""


class AnalyticsStore:
    """Manages transactional SQLite storage for streaming analytics."""

    def __init__(self, db_path: str = "data/realtime_analytics.db"):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_db()

    def get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn

    def init_db(self) -> None:
        with self.get_connection() as conn:
            conn.executescript(SCHEMA_SQL)
            conn.commit()

    def record_rejected(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: Optional[str],
        reason: str,
        raw_payload_b64: Optional[str],
    ) -> bool:
        now_utc = datetime.now(timezone.utc).isoformat()
        sql = """
        INSERT OR IGNORE INTO rejected_events (
            topic, kafka_partition, kafka_offset, kafka_key, reason, raw_payload_base64, rejected_at_utc
        ) VALUES (?, ?, ?, ?, ?, ?, ?);
        """
        with self.get_connection() as conn:
            conn.execute(sql, (topic, partition, offset, key, reason, raw_payload_b64, now_utc))
            conn.commit()
        return True

    
def process_event_transactional(
    self,
    event: Dict[str, Any],
    window_utc: str,
    topic: str,
    partition: int,
    offset: int,
) -> bool:
    """Processes a single event transactionally with idempotency."""

    # 1. Lấy dữ liệu từ event
    event_type = event["event_type"]
    customer_id = event["customer_id"]
    event_id = event["event_id"]
    event_time = event["event_time"]

    # 2. Chuyển event_time sang UTC
    event_time_dt = datetime.fromisoformat(
        event_time.replace("Z", "+00:00")
    )

    if event_time_dt.tzinfo is None:
        raise ValueError("event_time must not be naive")

    event_time_utc = (
        event_time_dt.astimezone(timezone.utc).isoformat()
    )

    # 3. Chuẩn bị dữ liệu
    payload_json = json.dumps(event)
    created_at_utc = datetime.now(timezone.utc).isoformat()

    # 4. Khởi tạo các giá trị tăng thêm
    order_delta = 0
    value_delta = 0
    view_delta = 0

    if event_type == "OrderCreated":
        order_delta = 1
        value_delta = event["total_amount"]

    elif event_type == "ProductViewed":
        view_delta = 1

    # 5. Bắt đầu transaction
    with self.get_connection() as conn:
        conn.execute("BEGIN IMMEDIATE")

        # 6. Deduplication
        cursor = conn.execute(
            """
            SELECT 1
            FROM processed_events
            WHERE event_id = ?
            """,
            (event_id,)
        )

        existing_event = cursor.fetchone()

        if existing_event is not None:
            conn.rollback()
            return False

        # 7. INSERT processed_events
        sql = """
            INSERT INTO processed_events (
                event_id,
                event_type,
                event_time_utc,
                window_start_utc,
                customer_id,
                topic,
                kafka_partition,
                kafka_offset,
                payload_json,
                created_at_utc
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
        """

        conn.execute(
            sql,
            (
                event_id,
                event_type,
                event_time_utc,
                window_utc,
                customer_id,
                topic,
                partition,
                offset,
                payload_json,
                created_at_utc
            )
        )

        # 8. INSERT customer_minute_activity
        sql = """
            INSERT OR IGNORE INTO customer_minute_activity (
                window_start_utc,
                customer_id,
                first_seen_utc
            )
            VALUES (?, ?, ?);
        """

        conn.execute(
            sql,
            (window_utc, customer_id, created_at_utc)
        )

        # 9. UPSERT minute_metrics
        sql = """
            INSERT INTO minute_metrics (
                window_start_utc,
                order_count,
                created_order_value_vnd,
                product_view_count,
                updated_at_utc
            )
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(window_start_utc) DO UPDATE SET
                order_count =
                    order_count + excluded.order_count,
                created_order_value_vnd =
                    created_order_value_vnd + excluded.created_order_value_vnd,
                product_view_count =
                    product_view_count + excluded.product_view_count,
                updated_at_utc = excluded.updated_at_utc;
        """

        conn.execute(
            sql,
            (
                window_utc,
                order_delta,
                value_delta,
                view_delta,
                created_at_utc
            )
        )

        # 10. Commit transaction
        conn.commit()

        return True

        
    def get_dashboard_metrics(self) -> List[Dict[str, Any]]:
        with self.get_connection() as conn:
            cursor = conn.execute("SELECT * FROM dashboard_minute ORDER BY window_start_utc ASC;")
            return [dict(row) for row in cursor.fetchall()]
