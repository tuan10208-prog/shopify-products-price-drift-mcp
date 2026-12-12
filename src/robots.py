#!/usr/bin/env python3
"""Pure-Python RFC 9309 robots.txt parser and matcher (supports * and $, never uses urllib.robotparser)."""

from __future__ import annotations

from dataclasses import dataclass
import re
import urllib.parse

OUR_USER_AGENT_TOKEN = "aureliashopifymonitor"


@dataclass(frozen=True)
class _RobotsRule:
    allow: bool
    raw_pattern: str
    pattern_len: int
    regex: re.Pattern[str]


def _compile_rfc9309_pattern(raw_pattern: str) -> re.Pattern[str]:
    """Compile an RFC 9309 path pattern supporting `*` wildcards and trailing `$` end anchor."""
    anchored_end = raw_pattern.endswith("$")
    body = raw_pattern[:-1] if anchored_end else raw_pattern
    parts: list[str] = ["^"]
    for ch in body:
        if ch == "*":
            parts.append(".*")
        else:
            parts.append(re.escape(ch))
    if anchored_end:
        parts.append("$")
    return re.compile("".join(parts))


def _extract_agent_product_token(raw_agent: str) -> str:
    """Normalize a User-agent line value to its RFC 9309 product token."""
    cleaned = raw_agent.strip().lower()
    if cleaned == "*":
        return "*"
    # RFC 9309 section 2.2.1: product tokens are [a-zA-Z_-] (ignore version/suffixes).
    match = re.match(r"^[a-z0-9_-]+", cleaned)
    return match.group(0) if match else cleaned


def _normalize_target_path(path_or_url: str) -> str:
    text = (path_or_url or "").strip()
    if not text:
        return "/"
    if "://" in text:
        parsed = urllib.parse.urlparse(text)
        path = parsed.path or "/"
        if parsed.query:
            return f"{path}?{parsed.query}"
        return path
    return text if text.startswith("/") else f"/{text}"


class RobotsPolicy:
    """RFC 9309 compliant robots.txt matcher for a single storefront host."""

    def __init__(self, rules: tuple[_RobotsRule, ...] = (), *, allow_all: bool = False) -> None:
        self._rules = rules
        self._allow_all = allow_all

    @classmethod
    def allow_everyone(cls) -> "RobotsPolicy":
        return cls(rules=(), allow_all=True)

    @classmethod
    def disallow_everyone(cls) -> "RobotsPolicy":
        return cls(
            rules=(
                _RobotsRule(
                    allow=False,
                    raw_pattern="/",
                    pattern_len=1,
                    regex=_compile_rfc9309_pattern("/"),
                ),
            ),
            allow_all=False,
        )

    @classmethod
    def parse(cls, robots_txt: str, *, user_agent_token: str = OUR_USER_AGENT_TOKEN) -> "RobotsPolicy":
        """Parse RFC 9309 robots.txt and bind the winning User-agent rule group(s)."""
        ua_tok = user_agent_token.strip().lower()
        text = (robots_txt or "").lstrip("\ufeff")

        groups: list[tuple[list[str], list[_RobotsRule]]] = []
        cur_agents: list[str] = []
        cur_rules: list[_RobotsRule] = []
        saw_rule_in_group = False

        for raw_line in text.splitlines():
            line = raw_line.split("#", 1)[0].strip()
            if not line or ":" not in line:
                continue
            field_raw, val_raw = line.split(":", 1)
            field = field_raw.strip().lower()
            val = val_raw.strip()

            if field == "user-agent":
                if saw_rule_in_group:
                    groups.append((cur_agents, cur_rules))
                    cur_agents = []
                    cur_rules = []
                    saw_rule_in_group = False
                tok = _extract_agent_product_token(val)
                if tok:
                    cur_agents.append(tok)
            elif field in ("allow", "disallow"):
                if not cur_agents:
                    # RFC 9309 ignores Allow/Disallow before any User-agent directive.
                    continue
                saw_rule_in_group = True
                if not val:
                    # Empty Disallow (or empty Allow) matches nothing per RFC 9309 section 2.2.2.
                    continue
                pattern = val if val.startswith("/") else f"/{val}"
                cur_rules.append(
                    _RobotsRule(
                        allow=(field == "allow"),
                        raw_pattern=pattern,
                        pattern_len=len(pattern),
                        regex=_compile_rfc9309_pattern(pattern),
                    )
                )

        if cur_agents or cur_rules:
            groups.append((cur_agents, cur_rules))

        # RFC 9309 section 2.2.1: longest matching non-wildcard product token wins; else '*' groups.
        specific_matches: list[tuple[int, list[_RobotsRule]]] = []
        wildcard_rules: list[_RobotsRule] = []
        for agents, rules in groups:
            best_len = 0
            has_wildcard = False
            for agent in agents:
                if agent == "*":
                    has_wildcard = True
                elif agent and agent == ua_tok:
                    # RFC 9309 section 2.2.1: exact case-insensitive product-token equality (no substring match,
                    # so 'User-agent: shopify' or 'monitor' groups never apply to us).
                    best_len = max(best_len, len(agent))
            if best_len > 0:
                specific_matches.append((best_len, rules))
            elif has_wildcard:
                wildcard_rules.extend(rules)

        if specific_matches:
            max_tok_len = max(length for length, _ in specific_matches)
            selected: list[_RobotsRule] = []
            for length, rules in specific_matches:
                if length == max_tok_len:
                    selected.extend(rules)
            return cls(rules=tuple(selected), allow_all=False)

        return cls(rules=tuple(wildcard_rules), allow_all=False)

    def is_allowed(self, path_or_url: str) -> bool:
        """Evaluate RFC 9309 longest-match precedence (Allow wins ties)."""
        if self._allow_all or not self._rules:
            return True
        target = _normalize_target_path(path_or_url)
        best_len = -1
        best_allow = True
        for rule in self._rules:
            if rule.regex.match(target):
                if rule.pattern_len > best_len:
                    best_len = rule.pattern_len
                    best_allow = rule.allow
                elif rule.pattern_len == best_len and rule.allow:
                    best_allow = True
        return best_allow
