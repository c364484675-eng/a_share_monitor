from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any


class TrackingJournalStore:
    """Persist cross-day board and stock tracking records for next-day validation."""

    def __init__(
        self,
        path: str | Path | None = None,
        *,
        max_records: int = 1500,
        persist: bool = True,
    ) -> None:
        self.path = Path(path) if path else (Path(__file__).resolve().parents[2] / "data_cache" / "tracking_journal.json")
        self.max_records = max(100, int(max_records))
        # persist=False keeps the journal purely in-memory — used by tests so
        # sample/fake runs never write into the real data_cache journal file.
        self.persist = persist
        self._loaded = False
        self._records: list[dict[str, Any]] = []

    def upsert(self, record: dict[str, Any]) -> dict[str, Any]:
        self._load()
        normalized = self._normalize_record(record)
        record_id = normalized["record_id"]
        for index, item in enumerate(self._records):
            if item.get("record_id") == record_id:
                self._records[index] = normalized
                self._save()
                return dict(normalized)
        self._records.append(normalized)
        self._records.sort(key=lambda item: (str(item.get("date", "")), float(item.get("created_ts", 0.0))), reverse=True)
        self._records = self._records[: self.max_records]
        self._save()
        return dict(normalized)

    def bulk_upsert(self, records: list[dict[str, Any]]) -> None:
        """Insert/replace many records with a single sort + disk write.

        Functionally equivalent to calling upsert() per record, but avoids
        re-serializing and rewriting the whole journal file on every record
        (which happens on every dashboard refresh).
        """
        if not records:
            return
        self._load()
        index_by_id = {item.get("record_id"): pos for pos, item in enumerate(self._records)}
        for record in records:
            normalized = self._normalize_record(record)
            record_id = normalized["record_id"]
            existing_pos = index_by_id.get(record_id)
            if existing_pos is not None:
                self._records[existing_pos] = normalized
            else:
                index_by_id[record_id] = len(self._records)
                self._records.append(normalized)
        self._records.sort(
            key=lambda item: (str(item.get("date", "")), float(item.get("created_ts", 0.0))),
            reverse=True,
        )
        self._records = self._records[: self.max_records]
        self._save()

    def all_records(self) -> list[dict[str, Any]]:
        self._load()
        return [dict(item) for item in self._records]

    def latest_dates(self, limit: int = 5) -> list[str]:
        self._load()
        dates: list[str] = []
        seen: set[str] = set()
        for item in self._records:
            date = str(item.get("date", "")).strip()
            if not date or date in seen:
                continue
            seen.add(date)
            dates.append(date)
            if len(dates) >= limit:
                break
        return dates

    def records_for_date(self, date: str, item_type: str | None = None) -> list[dict[str, Any]]:
        self._load()
        return [
            dict(item)
            for item in self._records
            if str(item.get("date", "")) == str(date)
            and (item_type is None or str(item.get("item_type", "")) == item_type)
        ]

    def best_records_by_name(self, date: str, item_type: str | None = None) -> dict[str, dict[str, Any]]:
        records = self.records_for_date(date, item_type=item_type)
        best: dict[str, dict[str, Any]] = {}
        for item in records:
            name = str(item.get("name", "")).strip()
            if not name:
                continue
            current = best.get(name)
            if current is None:
                best[name] = item
                continue
            current_score = float(current.get("score", 0.0) or 0.0)
            next_score = float(item.get("score", 0.0) or 0.0)
            if next_score > current_score or (
                next_score == current_score and float(item.get("created_ts", 0.0)) >= float(current.get("created_ts", 0.0))
            ):
                best[name] = item
        return best

    def _load(self) -> None:
        if self._loaded:
            return
        self._loaded = True
        if not self.persist:
            return
        try:
            if self.path.exists():
                payload = json.loads(self.path.read_text(encoding="utf-8"))
                records = payload.get("records", []) if isinstance(payload, dict) else []
                self._records = [self._normalize_record(item, save_id=False) for item in records if isinstance(item, dict)]
                self._records.sort(
                    key=lambda item: (str(item.get("date", "")), float(item.get("created_ts", 0.0))),
                    reverse=True,
                )
        except Exception:
            self._records = []

    def _save(self) -> None:
        if not self.persist:
            return
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(
                json.dumps({"records": self._records}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except Exception:
            pass

    def _normalize_record(self, record: dict[str, Any], *, save_id: bool = True) -> dict[str, Any]:
        created_at = str(record.get("created_at", "")).strip()
        date = str(record.get("date", "")).strip() or created_at[:10]
        item_type = str(record.get("item_type", "")).strip() or "board"
        source = str(record.get("source", "")).strip() or "unknown"
        name = str(record.get("name", "")).strip()
        symbol = str(record.get("symbol", "")).strip()
        normalized = {
            "record_id": str(record.get("record_id", "")).strip()
            or f"{date}:{item_type}:{source}:{symbol or name}",
            "date": date,
            "created_at": created_at or f"{date}T00:00:00",
            "created_ts": float(record.get("created_ts", 0.0) or time.time()),
            "item_type": item_type,
            "source": source,
            "stage": str(record.get("stage", "")).strip(),
            "name": name,
            "symbol": symbol,
            "change_pct": float(record.get("change_pct", 0.0) or 0.0),
            "score": float(record.get("score", 0.0) or 0.0),
            "opportunity_level": str(record.get("opportunity_level", "")).strip(),
            "summary": str(record.get("summary", "")).strip(),
            "notes": str(record.get("notes", "")).strip(),
            "parent_board": str(record.get("parent_board", "")).strip(),
            "tags": [str(item).strip() for item in (record.get("tags", []) or []) if str(item).strip()],
        }
        if not save_id and record.get("record_id"):
            normalized["record_id"] = str(record["record_id"])
        return normalized
