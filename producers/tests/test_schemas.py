"""Unit tests for producer message schemas — no Kafka required."""

import json
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from schemas import BidRequest, ClickEvent


class TestBidRequest:
    def _sample_row(self):
        return {
            "id": "1000009418151094273",
            "click": "0",
            "hour": "14102100",
            "C1": "1005",
            "banner_pos": "0",
            "site_id": "1fbe01fe",
            "site_domain": "f3845767",
            "site_category": "28905ebd",
            "app_id": "ecad2386",
            "app_domain": "7801e8d9",
            "app_category": "07d7df22",
            "device_id": "a99f214a",
            "device_ip": "ddd2926e",
            "device_model": "44956a24",
            "device_type": "1",
            "device_conn_type": "2",
            "C14": "15706",
            "C15": "320",
            "C16": "50",
            "C17": "1722",
            "C18": "0",
            "C19": "35",
            "C20": "100111",
            "C21": "79",
        }

    def test_from_csv_row_roundtrip(self):
        row = self._sample_row()
        msg = BidRequest.from_csv_row(row)
        assert msg.id == row["id"]
        assert msg.click == "0"
        assert msg.device_ip == "ddd2926e"

    def test_to_json_is_valid(self):
        row = self._sample_row()
        msg = BidRequest.from_csv_row(row)
        payload = json.loads(msg.to_json())
        assert "request_id" in payload
        assert "event_timestamp" in payload
        assert payload["site_id"] == "1fbe01fe"

    def test_partition_key_returns_ip(self):
        row = self._sample_row()
        msg = BidRequest.from_csv_row(row)
        assert msg.partition_key() == "ddd2926e"

    def test_partition_key_fallback_to_device_id(self):
        row = self._sample_row()
        row["device_ip"] = ""
        msg = BidRequest.from_csv_row(row)
        assert msg.partition_key() == "a99f214a"

    def test_missing_fields_use_empty_string(self):
        msg = BidRequest.from_csv_row({})
        assert msg.id == ""
        assert msg.click == "0"

    def test_unique_request_ids(self):
        row = self._sample_row()
        m1 = BidRequest.from_csv_row(row)
        m2 = BidRequest.from_csv_row(row)
        assert m1.request_id != m2.request_id


class TestClickEvent:
    def _sample_row(self):
        return {
            "ip": "83230.0",
            "app": "12",
            "device": "1",
            "os": "13",
            "channel": "497",
            "click_time": "2017-11-06 14:32:21",
            "is_attributed": "0",
            "attributed_time": "",
        }

    def test_from_csv_row_roundtrip(self):
        row = self._sample_row()
        msg = ClickEvent.from_csv_row(row)
        assert msg.ip == "83230.0"
        assert msg.is_attributed == "0"
        assert msg.attributed_time is None  # empty string -> None

    def test_to_json_is_valid(self):
        row = self._sample_row()
        msg = ClickEvent.from_csv_row(row)
        payload = json.loads(msg.to_json())
        assert "event_id" in payload
        assert "event_timestamp" in payload
        assert payload["channel"] == "497"

    def test_partition_key_returns_ip(self):
        row = self._sample_row()
        msg = ClickEvent.from_csv_row(row)
        assert msg.partition_key() == "83230.0"

    def test_attributed_time_preserved(self):
        row = self._sample_row()
        row["is_attributed"] = "1"
        row["attributed_time"] = "2017-11-06 14:33:05"
        msg = ClickEvent.from_csv_row(row)
        assert msg.attributed_time == "2017-11-06 14:33:05"

    def test_unique_event_ids(self):
        row = self._sample_row()
        m1 = ClickEvent.from_csv_row(row)
        m2 = ClickEvent.from_csv_row(row)
        assert m1.event_id != m2.event_id
