"""robots.txt rules (RFC 9309): longest match wins, `*` and `$` are wildcards, allow wins a tie.
urllib.robotparser is not used: it ignores wildcards and takes the first match."""
from __future__ import annotations

import re
from urllib.parse import unquote


class Robots:
    def __init__(self, text: str, agent: str):
        self.rules: list[tuple[int, bool, re.Pattern]] = []
        self.crawl_delay: float | None = None
        groups: dict[str, list[tuple[str, str]]] = {}
        names: list[str] = []
        reading_names = False
        for line in text.lstrip("\ufeff").splitlines():
            key, sep, value = line.split("#", 1)[0].partition(":")
            key, value = key.strip().lower(), value.strip()
            if not sep:
                continue
            if key == "user-agent":
                if not reading_names:
                    names = []
                names.append(value.lower())
                groups.setdefault(value.lower(), [])
                reading_names = True
                continue
            reading_names = False
            for name in names:
                groups[name].append((key, value))
        mine = [n for n in groups if n != "*" and n in agent.lower()]
        for key, value in groups[max(mine, key=len)] if mine else groups.get("*", []):
            if key in ("allow", "disallow") and value:
                self.rules.append((len(value), key == "allow", self._pattern(value)))
            elif key == "crawl-delay":
                try:
                    self.crawl_delay = float(value)
                except ValueError:
                    pass

    @staticmethod
    def _pattern(rule: str) -> re.Pattern:
        end = rule.endswith("$")
        body = ".*".join(re.escape(part) for part in unquote(rule.rstrip("$") if end else rule).split("*"))
        return re.compile(body + ("$" if end else ""), re.S)

    def allowed(self, path: str) -> bool:
        path = unquote(path)
        hits = [(length, allow) for length, allow, pattern in self.rules if pattern.match(path)]
        return max(hits)[1] if hits else True
