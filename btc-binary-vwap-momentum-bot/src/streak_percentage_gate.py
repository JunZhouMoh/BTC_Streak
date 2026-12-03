"""Persistent settings and runtime state for per-streak percentage gates."""

import json
import math
import os
import tempfile
import threading
from pathlib import Path


class StreakPercentageGates:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._lock = threading.RLock()
        self._settings = {}
        self._active = {}
        self._percentages = {}
        if self.path.exists():
            with self.path.open(encoding="utf-8") as file:
                self._settings = self._validate(json.load(file))

    @staticmethod
    def _validate(settings):
        if not isinstance(settings, dict):
            raise ValueError("Percentage gates must be an object keyed by streak length")
        clean = {}
        for key, gate in settings.items():
            if not isinstance(key, str) or key not in {str(n) for n in range(1, 11)}:
                raise ValueError("Percentage gate streak lengths must be 1 through 10")
            if not isinstance(gate, dict) or not isinstance(gate.get("enabled"), bool):
                raise ValueError(f"Streak {key}: percentage gate enabled must be true or false")
            start = gate.get("activate_pct")
            stop = gate.get("deactivate_pct")
            if (isinstance(start, bool) or isinstance(stop, bool)
                    or not isinstance(start, (int, float)) or not isinstance(stop, (int, float))
                    or not math.isfinite(start) or not math.isfinite(stop)
                    or not 0 <= start < stop <= 100):
                raise ValueError(f"Streak {key}: percentages must satisfy 0 ≤ X < Y ≤ 100")
            clean[key] = {"enabled": gate["enabled"], "activate_pct": start, "deactivate_pct": stop}
        return clean

    def update(self, settings):
        clean = self._validate(settings)
        with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temp_path = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", dir=self.path.parent,
                    prefix=".streak-gates-", suffix=".tmp", delete=False,
                ) as file:
                    temp_path = file.name
                    json.dump(clean, file, indent=2)
                    file.flush()
                    os.fsync(file.fileno())
                os.replace(temp_path, self.path)
            finally:
                if temp_path and os.path.exists(temp_path):
                    os.unlink(temp_path)
            for key in set(self._settings) | set(clean):
                if self._settings.get(key) != clean.get(key):
                    self._active.pop(key, None)
            self._settings = clean

    def refresh(self, percentages):
        with self._lock:
            self._percentages = dict(percentages)
            for key, gate in self._settings.items():
                percentage = self._percentages.get(int(key))
                if not gate["enabled"] or percentage is None:
                    self._active[key] = False
                elif self._active.get(key, False):
                    if percentage >= gate["deactivate_pct"]:
                        self._active[key] = False
                elif percentage <= gate["activate_pct"]:
                    self._active[key] = True

    def allows(self, streak_length):
        key = str(streak_length)
        with self._lock:
            gate = self._settings.get(key)
            return not gate or not gate["enabled"] or self._active.get(key, False)

    def settings(self):
        with self._lock:
            return {key: dict(value) for key, value in self._settings.items()}

    def status(self):
        with self._lock:
            return {
                key: {
                    "enabled": gate["enabled"],
                    "active": self._active.get(key, False),
                    "percentage": self._percentages.get(int(key)),
                }
                for key, gate in self._settings.items()
            }
