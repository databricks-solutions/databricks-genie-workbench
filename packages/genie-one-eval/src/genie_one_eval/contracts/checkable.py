"""The grammar of a fact's numbers and quoted values, and the one checkability rule (question_set 1.11).

``facts_match`` (scorers/facts.py) reads a fact's numbers (``NUMBER``, with the magnitudes and currencies below) and its
double-quoted values (``QUOTED``). The question-set contract refuses an expected fact that neither reads, through
``checkable_fact``, so the contract and the scorer keep one grammar: a fact is checkable exactly when the scorer can
check it. This module imports nothing from the scorers or the contracts, so both can import it without a cycle.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

CURRENCIES = "$€£¥"
MAGNITUDES = {"k": 3, "thousand": 3, "m": 6, "mn": 6, "million": 6, "b": 9, "bn": 9, "billion": 9,
              "tn": 12, "trillion": 12}
# Currency codes and words, before or after a number, as their symbol.
CURRENCY_WORDS = {"us$": "$", "usd": "$", "dollar": "$", "dollars": "$", "eur": "€", "euro": "€", "euros": "€",
                  "gbp": "£", "pound": "£", "pounds": "£", "jpy": "¥", "yen": "¥"}
_SP = "[ \t\N{NO-BREAK SPACE}]*"  # spacing between a number's parts (space, tab, no-break space), never a line break
_CUR_BEFORE = rf"[{CURRENCIES}]|(?i:US\$|USD|EUR|GBP|JPY)(?![A-Za-z])"
# After a number, a symbol counts only when no other number follows it ("3.9M $", not the "$" of "$5").
_CUR_AFTER = rf"[{CURRENCIES}](?!{_SP}[-−+]?\.?\d)|(?i:USD|EUR|GBP|JPY|dollars?|euros?|pounds?|yen)(?![A-Za-z])"
# A number: an optional sign and currency (code or symbol) before it, a magnitude after it in any
# case ("3.9M", "3.9 Million", "3.9mn"), then a percent ("%", "percent", "per cent") or a currency
# after it ("3.9M $", "3.9 million dollars"). Separators are commas between digit groups; a decimal
# may start with its point (".5%"); any spacing joins the parts, and a magnitude must end its word.
# A sign may come before or after the currency ("-$3.9M", "$-3.9M"). A number starts a token: never
# after a letter, digit or point, so "Q3" is a code and the "2026" of "2025-2026" isn't negative.
NUMBER = re.compile(
    rf"(?<![\w.])(?P<sign>[-−+])?(?:(?P<cur>{_CUR_BEFORE}){_SP})?(?P<sign2>[-−+])?"
    r"(?P<num>(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?|\.\d+)"
    rf"(?:{_SP}(?P<mag>(?i:thousand|million|billion|trillion|mn|bn|tn|k|m|b))(?![A-Za-z]))?"
    rf"(?:{_SP}(?P<pct>%|(?i:per{_SP}cent|percent)(?![A-Za-z]))|{_SP}(?P<cur2>{_CUR_AFTER}))?"
)


QUOTED = re.compile(r"[\"“”]([^\"“”]+)[\"“”]")  # a string in double quotes, straight or curly


def checkable_fact(fact: str) -> bool:
    """True when ``facts_match`` can check the fact: it names a number, or a non-blank double-quoted value."""
    text = fact or ""
    if NUMBER.search(QUOTED.sub(" ", text)):
        return True
    return any(s.strip() for s in QUOTED.findall(text))


@dataclass(frozen=True)
class ParsedNumber:
    value: Decimal  # magnitude applied: "$3.9M" -> 3900000
    unit: str  # "" | "%" | a currency symbol
    quantum: Decimal  # the precision it was written to: "3.9M" -> 100000, "3,900,000" -> 1
    text: str


def parse_numbers(text: str | None) -> list[ParsedNumber]:
    """Every number in ``text``, with separators removed, magnitude applied, unit kept."""
    out = []
    for m in NUMBER.finditer(text or ""):
        digits = m.group("num").replace(",", "")
        try:
            d = Decimal(digits)
        except InvalidOperation:
            continue
        places = len(digits.split(".")[1]) if "." in digits else 0
        scale = MAGNITUDES.get((m.group("mag") or "").lower(), 0)
        currency = m.group("cur") or m.group("cur2") or ""
        unit = "%" if m.group("pct") else CURRENCY_WORDS.get(currency.lower(), currency)
        if (m.group("sign") or m.group("sign2") or "") in ("-", "−"):
            d = -d
        out.append(ParsedNumber(value=d.scaleb(scale), unit=unit, quantum=Decimal(1).scaleb(scale - places),
                                text=m.group(0).strip()))
    return out
