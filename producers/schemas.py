"""
Message schema definitions for Kafka topics.
Avazu bid-requests and TalkingData click-events.
"""

import json
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Optional


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _new_uuid() -> str:
    return str(uuid.uuid4())


@dataclass
class BidRequest:
    """
    Avazu bid request message published to the 'bid-requests' Kafka topic.
    Fields map directly to the Avazu CTR prediction dataset columns.
    """
    # Original Avazu fields
    id: str
    click: str              # ground-truth label (0/1) — kept for offline evaluation
    hour: str               # format YYMMDDHH
    C1: str
    banner_pos: str
    site_id: str
    site_domain: str
    site_category: str
    app_id: str
    app_domain: str
    app_category: str
    device_id: str
    device_ip: str
    device_model: str
    device_type: str
    device_conn_type: str
    C14: str
    C15: str
    C16: str
    C17: str
    C18: str
    C19: str
    C20: str
    C21: str
    # Enrichment fields added by producer
    request_id: str = field(default_factory=_new_uuid)
    event_timestamp: str = field(default_factory=_now_iso)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    def partition_key(self) -> str:
        """Partition by device_ip for locality."""
        return self.device_ip or self.device_id or self.request_id

    @classmethod
    def from_csv_row(cls, row: dict) -> "BidRequest":
        return cls(
            id=row.get("id", ""),
            click=row.get("click", "0"),
            hour=row.get("hour", ""),
            C1=row.get("C1", ""),
            banner_pos=row.get("banner_pos", ""),
            site_id=row.get("site_id", ""),
            site_domain=row.get("site_domain", ""),
            site_category=row.get("site_category", ""),
            app_id=row.get("app_id", ""),
            app_domain=row.get("app_domain", ""),
            app_category=row.get("app_category", ""),
            device_id=row.get("device_id", ""),
            device_ip=row.get("device_ip", ""),
            device_model=row.get("device_model", ""),
            device_type=row.get("device_type", ""),
            device_conn_type=row.get("device_conn_type", ""),
            C14=row.get("C14", ""),
            C15=row.get("C15", ""),
            C16=row.get("C16", ""),
            C17=row.get("C17", ""),
            C18=row.get("C18", ""),
            C19=row.get("C19", ""),
            C20=row.get("C20", ""),
            C21=row.get("C21", ""),
        )


@dataclass
class ClickEvent:
    """
    TalkingData click event published to the 'click-events' Kafka topic.
    Fields map directly to TalkingData ad tracking dataset columns.
    """
    # Original TalkingData fields
    ip: str
    app: str
    device: str
    os: str
    channel: str
    click_time: str
    is_attributed: str      # ground-truth label (0/1) — kept for offline evaluation
    attributed_time: Optional[str] = None
    # Enrichment fields added by producer
    event_id: str = field(default_factory=_new_uuid)
    event_timestamp: str = field(default_factory=_now_iso)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    def partition_key(self) -> str:
        """Partition by IP for locality."""
        return self.ip or self.event_id

    @classmethod
    def from_csv_row(cls, row: dict) -> "ClickEvent":
        return cls(
            ip=row.get("ip", ""),
            app=row.get("app", ""),
            device=row.get("device", ""),
            os=row.get("os", ""),
            channel=row.get("channel", ""),
            click_time=row.get("click_time", ""),
            is_attributed=row.get("is_attributed", "0"),
            attributed_time=row.get("attributed_time") or None,
        )
