"""Persistent daily local-time windows for pausing automatic trading."""

import json
import os
import tempfile
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional


class TradingBlackoutSchedule:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._lock = threading.RLock()
        self._settings = {"enabled": False, "windows": []}
        if self.path.exists():
            with self.path.open(encoding="utf-8") as file:
                self._settings = self._validate(json.load(file))

    @staticmethod
    def _parse_time(value: Any) -> int:
        if not isinstance(value, str):
            raise ValueError("Blackout window times must use HH:MM")
        try:
            parsed = datetime.strptime(value, "%H:%M")
        except ValueError as exc:
            raise ValueError("Blackout window times must use HH:MM") from exc
        if parsed.strftime("%H:%M") != value:
            raise ValueError("Blackout window times must use HH:MM")
        return parsed.hour * 60 + parsed.minute

    @classmethod
    def _validate(cls, settings: Any) -> Dict[str, Any]:
        if not isinstance(settings, dict):
            raise ValueError("Blackout schedule must be an object")
        enabled = settings.get("enabled", False)
        windows = settings.get("windows", [])
        if not isinstance(enabled, bool):
            raise ValueError("Blackout schedule enabled must be true or false")
        if not isinstance(windows, list):
            raise ValueError("Blackout windows must be a list")

        clean: List[Dict[str, str]] = []
        for index, window in enumerate(windows):
            if not isinstance(window, dict):
                raise ValueError(f"Blackout window {index + 1} must be an object")
            start = window.get("start")
            end = window.get("end")
            start_minutes = cls._parse_time(start)
            end_minutes = cls._parse_time(end)
            if start_minutes == end_minutes:
                raise ValueError(f"Blackout window {index + 1} start and end must differ")
            clean.append({"start": start, "end": end})

        return {"enabled": enabled, "windows": clean}

    def settings(self) -> Dict[str, Any]:
        with self._lock:
            now = datetime.now().astimezone()
            return {
                "enabled": self._settings["enabled"],
                "windows": [dict(window) for window in self._settings["windows"]],
                "timezone": now.strftime("%Z %z").strip(),
            }

    def update(self, settings: Any) -> Dict[str, Any]:
        clean = self._validate(settings)
        with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temp_path: Optional[str] = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=self.path.parent,
                    prefix=".trading-blackout-",
                    suffix=".tmp",
                    delete=False,
                ) as file:
                    temp_path = file.name
                    json.dump(clean, file, indent=2)
                    file.flush()
                    os.fsync(file.fileno())
                os.replace(temp_path, self.path)
            finally:
                if temp_path and os.path.exists(temp_path):
                    os.unlink(temp_path)
            self._settings = clean
        return self.settings()

    def status(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        local_now = (now or datetime.now().astimezone()).astimezone()
        minute = local_now.hour * 60 + local_now.minute
        with self._lock:
            active_window = None
            if self._settings["enabled"]:
                for window in self._settings["windows"]:
                    start = self._parse_time(window["start"])
                    end = self._parse_time(window["end"])
                    blocked = (
                        start <= minute < end
                        if start < end
                        else minute >= start or minute < end
                    )
                    if blocked:
                        active_window = dict(window)
                        break
            return {
                "enabled": self._settings["enabled"],
                "blocked": active_window is not None,
                "local_time": local_now.strftime("%H:%M"),
                "timezone": local_now.strftime("%Z %z").strip(),
                "active_window": active_window,
            }
