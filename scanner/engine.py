"""What the scanner looks for, and how it reads a file of any size.

Two kinds of finding:

  malware   a YARA rule in scanner/rules/ matched (the EICAR test file, web
            shells, download-and-run one-liners)
  secret    something that must never be stored where others can read it:
            private keys, AWS access keys and secret keys, GitHub tokens, and
            card numbers (only numbers of a real card brand that pass the Luhn
            check, so order numbers and phone numbers are not reported)

The verdict is "infected" if any rule matched, else "sensitive" if a secret was
found, else "clean".

A file is read in blocks, so memory stays the same whatever its size. Each
block is scanned together with the end of the one before (OVERLAP bytes), so a
pattern that straddles two blocks is still found; a match that lies wholly in
that repeated part was already counted and is skipped.

A finding never contains the secret itself: only its kind, where it is, and
a hint (the first and last characters, the last four digits of a card) that is
enough for the owner to find it and useless to anyone else. Findings end up in
the logs and in Kibana.
"""
import glob
import hashlib
import os
import re
from dataclasses import dataclass, field

import yara

BLOCK = 1024 * 1024
OVERLAP = 4096              # longer than any pattern below
MAX_FINDINGS = 20           # per kind: enough to act on, and a bounded answer
RULES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "rules")


# --- secrets ------------------------------------------------------------------

def _hint_ends(value: bytes, keep: int = 4) -> str:
    text = value.decode("ascii", "replace")
    return f"{text[:keep]}…{text[-keep:]}"


def _brand(digits: str):
    """The card brand a number belongs to, from its first digits and length,
    or None (then it is not reported, whatever the Luhn check says)."""
    n = len(digits)
    if digits[0] == "4" and n in (13, 16, 19):
        return "visa"
    if (51 <= int(digits[:2]) <= 55 or 2221 <= int(digits[:4]) <= 2720) and n == 16:
        return "mastercard"
    if digits[:2] in ("34", "37") and n == 15:
        return "amex"
    if (digits[:4] == "6011" or digits[:2] == "65" or 644 <= int(digits[:3]) <= 649) and 16 <= n <= 19:
        return "discover"
    return None


def luhn_ok(digits: str) -> bool:
    """The Luhn check every card number passes: double every second digit
    from the right, add up the digits, the total ends in 0."""
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


@dataclass(frozen=True)
class SecretPattern:
    kind: str
    description: str
    regex: re.Pattern
    hint: callable               # match -> the hint shown instead of the value (None: no hint)
    check: callable = None       # match -> True if it really is one (None: always)


def _card_check(m) -> bool:
    digits = re.sub(rb"[ -]", b"", m.group(0)).decode()
    return 13 <= len(digits) <= 19 and _brand(digits) is not None and luhn_ok(digits)


def _card_hint(m) -> str:
    digits = re.sub(rb"[ -]", b"", m.group(0)).decode()
    return f"{_brand(digits)} …{digits[-4:]}"


SECRET_PATTERNS = (
    SecretPattern("private_key", "a private key (PEM)",
                  re.compile(rb"-----BEGIN (?:RSA |EC |DSA |OPENSSH |PGP |ENCRYPTED )?PRIVATE KEY(?: BLOCK)?-----"),
                  hint=lambda m: None),
    SecretPattern("aws_access_key_id", "an AWS access key ID",
                  re.compile(rb"(?<![A-Z0-9])(?:AKIA|ASIA)[A-Z0-9]{16}(?![A-Z0-9])"),
                  hint=lambda m: _hint_ends(m.group(0))),
    SecretPattern("aws_secret_access_key", "an AWS secret access key",
                  re.compile(rb"(?i)aws_?secret_?(?:access_?)?key[\"']?\s*[:=]\s*[\"']?([A-Za-z0-9/+]{40})(?![A-Za-z0-9/+])"),
                  hint=lambda m: _hint_ends(m.group(1), 2)),
    SecretPattern("github_token", "a GitHub access token",
                  re.compile(rb"(?<![A-Za-z0-9_])gh[pousr]_[A-Za-z0-9]{36,255}(?![A-Za-z0-9_])"),
                  hint=lambda m: _hint_ends(m.group(0))),
    SecretPattern("card_number", "a payment card number",
                  re.compile(rb"(?<![0-9])(?:[0-9][ -]?){12,18}[0-9](?![0-9])"),
                  hint=_card_hint, check=_card_check),
)


# --- the rules ----------------------------------------------------------------

def load_rules(rules_dir: str = RULES_DIR):
    """(compiled YARA rules, a short fingerprint of the rule files). The
    fingerprint says which rules gave a verdict."""
    paths = sorted(glob.glob(os.path.join(rules_dir, "*.yar")))
    if not paths:
        raise ValueError(f"no YARA rules (*.yar) in {rules_dir}")
    digest = hashlib.sha256()
    for path in paths:
        with open(path, "rb") as f:
            digest.update(os.path.basename(path).encode() + b"\0" + f.read())
    rules = yara.compile(filepaths={os.path.splitext(os.path.basename(p))[0]: p for p in paths})
    return rules, digest.hexdigest()[:12]


# --- scanning -----------------------------------------------------------------

@dataclass
class Result:
    verdict: str = "clean"
    findings: list = field(default_factory=list)
    bytes: int = 0

    def as_dict(self) -> dict:
        return {"verdict": self.verdict, "findings": self.findings, "bytes": self.bytes}


class Scanner:
    def __init__(self, rules_dir: str = RULES_DIR):
        self.rules, self.rules_version = load_rules(rules_dir)
        self.rule_names = sorted(r.identifier for r in self.rules)

    def scan_bytes(self, data: bytes) -> Result:
        return self.scan_stream([data])

    def scan_stream(self, blocks) -> Result:
        """Scan bytes that arrive in pieces of any size (an iterable of bytes)."""
        result = Result()
        malware = {}                      # rule name -> finding (once per rule)
        secrets = {}                      # kind -> [findings]
        seen = set()                      # (kind, absolute offset): no finding twice
        tail = b""
        for block in _reblock(blocks):
            window = tail + block
            base = result.bytes - len(tail)       # where `window` starts in the file
            for match in self.rules.match(data=window):
                if match.rule not in malware:
                    malware[match.rule] = {"type": "malware", "rule": match.rule,
                                           "description": match.meta.get("description", ""),
                                           "severity": match.meta.get("severity", "")}
            for pattern in SECRET_PATTERNS:
                found = secrets.setdefault(pattern.kind, [])
                for m in pattern.regex.finditer(window):
                    if m.end() <= len(tail) or len(found) >= MAX_FINDINGS:
                        continue          # already scanned with the block before, or enough
                    if pattern.check is not None and not pattern.check(m):
                        continue
                    key = (pattern.kind, base + m.start())
                    if key in seen:
                        continue
                    seen.add(key)
                    finding = {"type": "secret", "kind": pattern.kind, "description": pattern.description,
                               "offset": base + m.start()}
                    hint = pattern.hint(m)
                    if hint:
                        finding["hint"] = hint
                    found.append(finding)
            result.bytes += len(block)
            tail = window[-OVERLAP:]
        result.findings = list(malware.values()) + [f for kind in secrets.values() for f in kind]
        if malware:
            result.verdict = "infected"
        elif result.findings:
            result.verdict = "sensitive"
        return result


def _reblock(blocks):
    """The same bytes, in blocks of BLOCK bytes (the last one shorter), so
    scanning works the same however the caller cut them up."""
    pending = bytearray()
    for piece in blocks:
        pending += piece
        while len(pending) >= BLOCK:
            yield bytes(pending[:BLOCK])
            del pending[:BLOCK]
    if pending:
        yield bytes(pending)
