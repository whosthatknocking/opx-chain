"""Fixture-only public normalization for four official US macro sources.

Use `macro_source_capability` to check the version and fixture/live support.
`read_macro_source_snapshot` accepts only explicit, already received
`FixtureEvidence`. Nothing in this module fetches, caches or reads a fixture
file. Source URLs identify publications, not approved acquisition scope.

Results are strict JSON dictionaries. The snapshot receipt identifies its
latest usable raw revision; each record has its own receipt and raw SHA-256.
An event's optional `original` carries those same provenance fields plus the
earliest verified schedule values. No raw markup is returned.

Treasury calendar dates are supplied by the caller, never inferred. BLS
floating release times are read as Eastern wall time; ambiguous or nonexistent
local times are not scheduled. Date-only events retain a null start instant.
"""

# pylint: disable=too-many-lines

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import hashlib
from html.parser import HTMLParser
import json
import math
import re
import time
from typing import Callable, Iterator
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from opx_chain.timestamps import parse_exact_iso_instant

MACRO_SOURCE_SCHEMA_VERSION = 1
MAX_SOURCE_BYTES = 2 * 1024 * 1024
MAX_SNAPSHOT_BYTES = 15 * 1024
MAX_SOURCE_SECONDS = 3
MAX_RECORDS = 16
MAX_REVISIONS = 4
MAX_SESSIONS = 400
_UPCOMING_DAYS = 90

_TREASURY = "treasury_par_yields"
_TARGET = "fed_target_range"
_FOMC = "fed_fomc_schedule"
_BLS = "bls_release_schedule"
_SOURCES = {
    _TREASURY: "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
               "TextView?type=yield",
    _TARGET: "https://www.federalreserve.gov/fomc/fundsrate.htm",
    _FOMC: "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm",
    _BLS: "https://www.bls.gov/schedule/news_release/bls.ics",
}
_MODES = ("reuse_only", "auto", "fetch_latest")
_MONTHS = (
    "January February March April May June July August September October November December"
).split()
_MONTH_MAP = {key.lower(): i for i, month in enumerate(_MONTHS, 1)
              for key in (month, month[:3])} | {"sept": 9}
_EVENT_FIELDS = ("date", "starts_at", "date_precision", "certainty", "reference_period")
_VOID_TAGS = frozenset(
    "area base br col embed hr img input link meta param source track wbr".split()
)


@dataclass(frozen=True)
class FixtureRevision:
    """One injected UTF-8 publication revision with aware receipt instants."""

    content: bytes
    first_received_at: datetime
    verified_at: datetime


@dataclass(frozen=True)
class FixtureEvidence:
    """Retained revisions and optional Treasury calendar coverage with receipt proof."""

    revisions: tuple[FixtureRevision, ...]
    publication_sessions: tuple[date, ...] = ()
    calendar_revision: str | None = None
    calendar_first_received_at: datetime | None = None
    calendar_verified_at: datetime | None = None


class _EvidenceError(ValueError):
    pass


def macro_source_capability(source_id: str) -> dict:
    """Describe a fixture normalization interface, not live source availability."""
    url = _SOURCES.get(source_id)
    return {
        "schema_version": MACRO_SOURCE_SCHEMA_VERSION,
        "source_id": source_id,
        "source_url": url,
        "adapter_revision": f"{source_id}-v1" if url else None,
        "fixture_only": url is not None,
        "normalized_evidence_supported": url is not None,
        "live_acquisition_supported": False,
        "fetch_modes": list(_MODES) if url else [],
    }


def _encode(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise _EvidenceError("INVALID_RECEIPT")
    return value.astimezone(timezone.utc)


def _deadline_check(deadline: float) -> None:
    if time.monotonic() >= deadline:
        raise _EvidenceError("DEADLINE_EXCEEDED")


@dataclass
class _Node:
    tag: str
    attrs: dict[str, str] = field(default_factory=dict)
    children: list[_Node | str] = field(default_factory=list)

    def walk(self, tag: str | None = None) -> Iterator[_Node]:
        """Yield nodes in document order."""
        if tag is None or self.tag == tag:
            yield self
        for child in self.children:
            if isinstance(child, _Node):
                yield from child.walk(tag)

    def text(self) -> str:
        """Extract cell text but not inline footnotes or scripts."""
        if self.tag in {"style", "script", "sup"}:
            return ""
        return " ".join(
            child.text() if isinstance(child, _Node) else child for child in self.children
        ).strip()

    def has_class(self, name: str) -> bool:
        """Match a whole HTML class token."""
        return name in self.attrs.get("class", "").split()


class _Markup(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.root = _Node("")
        self.stack = [self.root]

    def handle_starttag(self, tag, attrs):
        if tag in {"td", "th", "tr"}:
            while self.stack[-1].tag in ({"td", "th", "tr"} if tag == "tr" else {"td", "th"}):
                self.stack.pop()
        node = _Node(tag, {key: value or "" for key, value in attrs})
        self.stack[-1].children.append(node)
        if tag not in _VOID_TAGS:
            if len(self.stack) >= 64:
                raise _EvidenceError("INVALID_SOURCE")
            self.stack.append(node)

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, 0, -1):
            if self.stack[index].tag == tag:
                del self.stack[index:]
                break

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        self.handle_endtag(tag)

    def handle_data(self, data):
        self.stack[-1].children.append(data)


def _markup(text: str, check: Callable[[], None]) -> _Node:
    parser = _Markup()
    for offset in range(0, len(text), 8192):
        check()
        parser.feed(text[offset:offset + 8192])
    parser.close()
    return parser.root


def _clean(text: str) -> str:
    return " ".join(text.split()).translate(str.maketrans({"\u2013": "-", "\u2014": "-",
                                                         "\u2212": "-", "\u2011": "-"}))


def _key(text: str) -> str:
    return re.sub(r"[^a-z0-9]", "", text.lower())


def _date(value: str, year: int | None = None) -> date:
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return date.fromisoformat(value)
    numeric = re.fullmatch(r"([0-9]{1,2})/([0-9]{1,2})/([0-9]{4})", value)
    if numeric:
        month, day, full_year = map(int, numeric.groups())
        return date(full_year, month, day)
    named = re.fullmatch(r"([A-Za-z]+)\.? +([0-9]{1,2})(?:,? +([0-9]{4}))?", value)
    if named and named[1].lower() in _MONTH_MAP and (named[3] or year):
        named_year = int(named[3]) if named[3] else year
        return date(named_year, _MONTH_MAP[named[1].lower()], int(named[2]))
    raise ValueError("unsupported source date")


def _decimal_rate(value: str) -> float:
    value = value.removesuffix("%").strip()
    if re.fullmatch(r"[+-]?[0-9]{1,3}(?:\.[0-9]{1,6})?", value):
        return float(value)
    raise ValueError("unsupported decimal rate")


def _target_rate(value: str) -> float:
    fraction = re.fullmatch(r"(?:(\d{1,3})[- ])?(\d{1,2})/(\d{1,2})",
                            value.removesuffix("%").strip(), re.ASCII)
    if fraction:
        whole, numerator, denominator = map(int, fraction.groups("0"))
        if 0 < numerator < denominator:
            return whole + numerator / denominator
    return _decimal_rate(value)


def _yield_value(value: str) -> float | None:
    try:
        return _decimal_rate(value)
    except ValueError:
        return None


def _cells(table: _Node) -> Iterator[list[_Node]]:
    for row in table.walk("tr"):
        yield [cell for cell in row.children
               if isinstance(cell, _Node) and cell.tag in {"th", "td"}]


def _yield_columns(cells: list[_Node]) -> tuple[int, int, int] | None:
    headings = [_key(cell.text()) for cell in cells]
    parts = (
        {"date", "newdate"},
        {"2yr", "2year", "2years", "2y", "tc2year", "bc2year"},
        {"10yr", "10year", "10years", "10y", "tc10year", "bc10year"},
    )
    indices = [next((i for i, cell in enumerate(cells)
                     if headings[i] in names or _key(cell.attrs.get("data-field", "")) in names),
                    None) for names in parts]
    if all(index is not None for index in indices) and len(set(indices)) == 3:
        return tuple(indices)
    return None


def _matching_table(root: _Node, columns_for: Callable, check: Callable) -> tuple[list, tuple]:
    matches = []
    for table in root.walk("table"):
        columns = None
        rows = []
        for cells in _cells(table):
            check()
            if columns is None:
                columns = columns_for(cells)
            else:
                rows.append(cells)
        if columns is not None:
            matches.append((rows, columns))
    if len(matches) != 1:
        raise _EvidenceError("INVALID_SOURCE")
    return matches[0]


def _record_once(rows: dict, key: str, row: dict | None) -> bool:
    if key in rows and rows[key] != row:
        rows[key] = None
        return False
    rows[key] = row
    return True


def _parse_yields(root: _Node, received_on: date, check: Callable) -> tuple[list[dict], bool]:
    table, (day_idx, two_idx, ten_idx) = _matching_table(root, _yield_columns, check)
    rows: dict[str, dict | None] = {}
    partial = False
    for cells in table:
        check()
        if not cells or all(cell.tag == "th" for cell in cells):
            continue
        values = [_clean(cell.text()) for cell in cells]
        try:
            observed = _date(values[day_idx])
        except (ValueError, IndexError):
            partial = True
            continue
        try:
            if observed.year != received_on.year or observed > received_on:
                raise ValueError("not applicable to the retained current-year table")
            two, ten = (_yield_value(values[i]) for i in (two_idx, ten_idx))
            row = None if two is None and ten is None else {
                "observed_on": observed.isoformat(), "date_precision": "DAY",
                "yield_2y_pct": two, "yield_10y_pct": ten,
            }
            partial |= two is None or ten is None
        except (ValueError, IndexError):
            row, partial = None, True
        partial |= not _record_once(rows, observed.isoformat(), row)
    return [row for row in rows.values() if row is not None], partial


def _target_columns(cells: list[_Node]) -> tuple[int, int] | None:
    headings = [_key(cell.text()) for cell in cells]
    date_cols = {"date", "effectivedate", "dateeffective"}
    level_cols = {"level", "levelpercent", "targetrange", "targetrangepercent",
                  "targetlevel", "targetlevelpercent", "federalfundstargetrange"}
    day = next((i for i, key in enumerate(headings) if key in date_cols), None)
    # Change may be a grouped Increase/Decrease header; level remains the last cell.
    if day == 0 and headings[-1] in level_cols:
        return day, -1
    return None


def _target_row(observed: date, value: str) -> dict:
    bounds = re.split(r"\s+to\s+|\s+-\s+", value, maxsplit=1, flags=re.I)
    if len(bounds) == 1:
        # An unspaced hyphen is allowed only between plain decimal bounds.
        if "/" in value:
            raise ValueError("ambiguous fractional range")
        bounds = re.split(r"(?<=[0-9%])-(?=[+\-]?[0-9])", value, maxsplit=1)
    if len(bounds) != 2:
        raise ValueError("not a two-bound range")
    lower, upper = (_target_rate(bound.strip()) for bound in bounds)
    if lower >= upper:
        raise ValueError("not an ordered range")
    return {"observed_on": observed.isoformat(), "date_precision": "DAY",
            "lower_pct": lower, "upper_pct": upper}


def _parse_target(root: _Node, cutoff: date, check: Callable) -> tuple[list[dict], bool]:
    table, (day_idx, level_idx) = _matching_table(root, _target_columns, check)
    rows: dict[str, dict | None] = {}
    year = None
    unknown_date = False
    for cells in table:
        check()
        if not cells:
            continue
        values = [_clean(cell.text()) for cell in cells]
        if len(values) == 1 and re.fullmatch(r"[0-9]{4}", values[0]):
            year = int(values[0])
            continue
        try:
            observed = _date(values[day_idx], year)
        except ValueError:
            # Ignore only table headers, not an unplaceable policy observation.
            unknown_date |= any(cell.tag == "td" for cell in cells)
            continue
        try:
            row = _target_row(observed, values[level_idx])
        except ValueError:
            row = None
        _record_once(rows, observed.isoformat(), row)
    current = max((key for key in rows if key <= cutoff.isoformat()), default=None)
    # Do not turn an older, previously valid range into today's target when the
    # most recent applicable official row is unreadable or is a point target.
    if unknown_date or current is None or rows[current] is None:
        return [], True
    return [rows[current]], False


# pylint: disable-next=too-many-arguments
def _event(kind: str | None, identity: str, day: date | None, *, starts: datetime | None = None,
           certainty: str, status: str = "SCHEDULED", period: str | None = None) -> dict:
    return {
        "event_kind": kind, "event_id": identity, "date": day.isoformat() if day else None,
        "starts_at": starts.isoformat() if starts else None,
        "date_precision": "TIME" if starts else "DAY" if day else None,
        "certainty": certainty, "status": status, "reference_period": period,
    }


def _fomc_dates(months: str, days: str, year: int) -> tuple[date, date]:
    month_parts = re.split(r"\s*[/\-]\s*", months)
    day_parts = re.split(r"\s*-\s*", days.rstrip("*").strip())
    if (len(month_parts) not in {1, 2} or len(day_parts) not in {1, 2}
            or any(not re.fullmatch(r"[0-9]{1,2}", part) for part in day_parts)):
        raise ValueError("invalid meeting range")
    first_m, last_m = (_MONTH_MAP[part.lower().rstrip(".")] for part in
                       (month_parts[0], month_parts[-1]))
    start = date(year, first_m, int(day_parts[0]))
    end = date(year + (last_m < first_m), last_m, int(day_parts[-1]))
    if start > end or (end - start).days > 7:
        raise ValueError("invalid meeting range")
    return start, end


def _field(node: _Node, cls: str) -> str:
    return next((_clean(child.text()) for child in node.walk() if child.has_class(cls)), "")


def _fomc_row(node: _Node, year: int | None) -> dict | None:
    months, days = (_field(node, f"fomc-meeting__{key}") for key in ("month", "date"))
    if (node.attrs.get("data-meeting-type", "regular").lower() != "regular"
            or re.search(r"unscheduled|notation|conference call|organizational",
                         months + " " + days, re.I)):
        return None
    identity = node.attrs.get("data-meeting-id")
    decision = node.attrs.get("data-decision-date")
    status = node.attrs.get("data-meeting-status", "SCHEDULED").upper()
    if (year is None or status not in {"SCHEDULED", "CANCELLED"}
            or (identity and not re.fullmatch(r"[A-Za-z0-9_.:-]{1,100}", identity))):
        raise ValueError("unidentified meeting row")
    start, end = _fomc_dates(months, days, year)
    event_day = _date(decision) if decision else end
    row = _event("FOMC", identity or "", event_day,
                 certainty="SCHEDULED" if decision else "TENTATIVE", status=status)
    return dict(row, meeting_year=year, meeting_start_date=start.isoformat(),
                meeting_end_date=end.isoformat(), identity_scope="OFFICIAL" if identity
                else "REVISION")


def _parse_fomc(root: _Node, check: Callable) -> tuple[list[dict], bool]:
    rows = []
    partial = False
    year = None
    for node in root.walk():
        check()
        if node.tag in {"h2", "h3", "h4"}:
            match = re.fullmatch(r"([0-9]{4}) FOMC Meetings", _clean(node.text()), re.I)
            if match:
                year = int(match[1])
        if node.has_class("fomc-meeting"):
            try:
                row = _fomc_row(node, year)
            except (ValueError, KeyError, OverflowError):
                partial = True
            else:
                if row is not None:
                    rows.append(row)
    if year is None:
        raise _EvidenceError("INVALID_SOURCE")
    return rows, partial


def _ical_lines(text: str, check: Callable) -> Iterator[str]:
    pending = ""
    for line in text.splitlines():
        check()
        if line.startswith((" ", "\t")):
            if not pending:
                raise _EvidenceError("INVALID_SOURCE")
            pending += line[1:]
        else:
            if pending:
                yield pending
            pending = line
        if len(pending) > 8192:
            raise _EvidenceError("INVALID_SOURCE")
    if pending:
        yield pending


# pylint: disable-next=too-many-locals,too-many-branches
def _ical_events(text: str, check: Callable) -> tuple[list[tuple[dict, bool]], str | None]:
    stack: list[str] = []
    blocks = 0
    event: dict = {}
    invalid = False
    method = None
    events = []
    keys = {"UID", "SUMMARY", "DTSTART", "STATUS", "SEQUENCE", "DTSTAMP", "LAST-MODIFIED",
            "RRULE", "RDATE", "RECURRENCE-ID", "EXDATE"}
    for line in _ical_lines(text, check):
        header, sep, value = line.partition(":")
        name, _, parameters = header.partition(";")
        name = name.upper()
        if not sep or not name:
            raise _EvidenceError("INVALID_SOURCE")
        if name == "BEGIN":
            block = value.upper()
            if not stack:
                if block != "VCALENDAR" or blocks:
                    raise _EvidenceError("INVALID_SOURCE")
                blocks += 1
            if block == "VEVENT":
                if stack != ["VCALENDAR"]:
                    raise _EvidenceError("INVALID_SOURCE")
                event, invalid = {}, False
            stack.append(block)
            if len(stack) > 8:
                raise _EvidenceError("INVALID_SOURCE")
        elif name == "END":
            if not stack or stack.pop() != value.upper():
                raise _EvidenceError("INVALID_SOURCE")
            if value.upper() == "VEVENT":
                events.append((event, invalid))
        elif stack == ["VCALENDAR"] and name == "METHOD":
            if method is not None:
                raise _EvidenceError("INVALID_SOURCE")
            method = value.upper()
        elif stack == ["VCALENDAR", "VEVENT"] and name in keys:
            candidate = (parameters, value)
            invalid |= name in event and event[name] != candidate
            event[name] = candidate
        elif not stack:
            raise _EvidenceError("INVALID_SOURCE")
    if stack or blocks != 1:
        raise _EvidenceError("INVALID_SOURCE")
    return events, method


def _bls_properties(text: str, check: Callable) -> tuple[list[tuple[dict, bool]], bool]:
    events, method = _ical_events(text, check)
    if method != "CANCEL":
        return events, True
    cancellations = []
    for event, invalid in events:
        check()
        status = event.get("STATUS", ("", "CANCELLED"))
        event["STATUS"] = ("", "CANCELLED")
        cancellations.append((event, invalid or status != ("", "CANCELLED")))
    return cancellations, False


def _bls_start(parameters: str, value: str, eastern: ZoneInfo) -> tuple[date, datetime | None]:
    params = {}
    for item in parameters.split(";") if parameters else ():
        key, sep, val = item.partition("=")
        key = key.upper()
        if not sep or key not in {"TZID", "VALUE"} or key in params:
            raise ValueError("invalid DTSTART parameters")
        params[key] = val.strip('"')
    declared = params.get("VALUE", "").upper()
    if declared == "DATE" and "TZID" not in params and re.fullmatch(r"[0-9]{8}", value):
        return datetime.strptime(value, "%Y%m%d").date(), None
    if declared not in {"", "DATE-TIME"}:
        raise ValueError("unsupported DTSTART precision")
    match = re.fullmatch(r"([0-9]{8}T[0-9]{6})(Z|[+-][0-9]{4})?", value)
    if not match:
        raise ValueError("invalid DTSTART")
    if match[2]:
        if "TZID" in params:
            raise ValueError("conflicting timezone declarations")
        starts = parse_exact_iso_instant(value)
    else:
        local = datetime.strptime(match[1], "%Y%m%dT%H%M%S")
        zone = ZoneInfo(params["TZID"]) if "TZID" in params else eastern
        instants = {local.replace(tzinfo=zone, fold=fold).astimezone(timezone.utc)
                    for fold in (0, 1)}
        valid = [instant for instant in instants
                 if instant.astimezone(zone).replace(tzinfo=None) == local]
        if len(valid) != 1:
            raise ValueError("ambiguous or nonexistent local DTSTART")
        starts = valid[0]
    return starts.astimezone(eastern).date(), starts


def _bls_identity(summary: str) -> tuple[str | None, str | None]:
    match = re.fullmatch(r"(Consumer Price Index|Employment Situation)"
                         r"(?: for ([A-Za-z]+) ([0-9]{4}))?", _clean(summary), re.I)
    if not match:
        return None, None
    kind = "CPI" if match[1].lower() == "consumer price index" else "EMPLOYMENT"
    month = _MONTH_MAP.get(match[2].lower()) if match[2] else None
    period = f"{match[3]}-{month:02d}" if month else None
    return kind, period


def _ical_instant(properties: dict) -> tuple[str | None, str | None]:
    for name in ("LAST-MODIFIED", "DTSTAMP"):
        if name in properties:
            params, value = properties[name]
            if params or not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z", value):
                raise ValueError("invalid revision instant")
            return name, parse_exact_iso_instant(value).isoformat()
    return None, None


def _bls_sequence(properties: dict) -> int | None:
    params, value = properties.get("SEQUENCE", ("", "0"))
    if not params and re.fullmatch(r"[0-9]{1,9}", value):
        return int(value)
    return None


def _bls_row(properties: dict, eastern: ZoneInfo) -> dict | None:
    kind, period = _bls_identity(properties.get("SUMMARY", ("", ""))[1])
    status = properties.get("STATUS", ("", ""))[1].upper()
    if kind is None and (status != "CANCELLED" or "SUMMARY" in properties):
        return None
    uid = properties.get("UID", ("", ""))[1]
    sequence = _bls_sequence(properties)
    if (not re.fullmatch(r"[\x21-\x7e]{1,160}", uid)
            or sequence is None
            or status not in {"", "CONFIRMED", "TENTATIVE", "CANCELLED"}
            or any(name in properties for name in ("RRULE", "RDATE", "RECURRENCE-ID", "EXDATE"))):
        raise ValueError("unsupported event identity")
    if "DTSTART" in properties:
        day, starts = _bls_start(*properties["DTSTART"], eastern)
    elif status == "CANCELLED":
        day, starts = None, None
    else:
        raise ValueError("missing DTSTART")
    row = _event(kind, uid, day, starts=starts, certainty=status if status in
                 {"CONFIRMED", "TENTATIVE"} else "SCHEDULED",
                 status="CANCELLED" if status == "CANCELLED" else "SCHEDULED", period=period)
    return dict(row, sequence=sequence, identity_scope="OFFICIAL")


def _bls_revision_fields(properties: dict, received_at: datetime, *, invalid: bool) -> dict:
    if invalid:
        return {"sequence": None, "revision_at": None, "revision_basis": None}
    basis, revision_at = _ical_instant(properties)
    if revision_at and parse_exact_iso_instant(revision_at) > received_at:
        raise ValueError("revision time after receipt")
    return {
        "sequence": _bls_sequence(properties), "revision_at": revision_at, "revision_basis": basis,
    }


def _bls_conflict_row(properties: dict, order: dict) -> dict | None:
    kind, period = _bls_identity(properties.get("SUMMARY", ("", ""))[1])
    uid = properties.get("UID", ("", ""))[1]
    if kind and re.fullmatch(r"[\x21-\x7e]{1,160}", uid):
        row = _event(kind, uid, None, certainty="SCHEDULED", status="CONFLICT", period=period)
        return dict(row, **order, identity_scope="OFFICIAL")
    return None


def _parse_bls(text: str, eastern: ZoneInfo, received_at: datetime,
               check: Callable) -> tuple[list[dict], bool, bool]:
    rows = []
    partial = False
    events, complete_schedule = _bls_properties(text, check)
    for properties, invalid in events:
        check()
        malformed = False
        try:
            row = _bls_row(properties, eastern)
        except (ValueError, ZoneInfoNotFoundError, OverflowError):
            malformed, row = True, None
        if row is None and not malformed:
            continue
        try:
            order = _bls_revision_fields(properties, received_at, invalid=invalid)
        except ValueError:
            malformed, row = True, None
            order = {"sequence": None, "revision_at": None, "revision_basis": None}
        partial |= malformed or invalid
        if malformed:
            row = _bls_conflict_row(properties, order)
        if row is not None:
            if invalid:
                row["status"] = "CONFLICT"
            row.update(order)
            rows.append(row)
    return rows, partial, complete_schedule


@dataclass(frozen=True)
class _Revision:
    content: bytes
    content_sha256: str
    first_received_at: datetime
    verified_at: datetime

    def receipt(self) -> dict:
        """Expose the exact source hash and normalized receipt clock."""
        return {
            "content_sha256": self.content_sha256,
            "first_received_at": self.first_received_at.isoformat(),
            "verified_at": self.verified_at.isoformat(),
        }


@dataclass(frozen=True)
class _AcceptedRevision:
    revision: _Revision
    records: list[dict]
    complete_schedule: bool


def _revisions(evidence: FixtureEvidence, cutoff: datetime, check: Callable) -> list[_Revision]:
    if not isinstance(evidence, FixtureEvidence) or not isinstance(evidence.revisions, tuple):
        raise _EvidenceError("INVALID_EVIDENCE")
    if len(evidence.revisions) > MAX_REVISIONS:
        raise _EvidenceError("TOO_MANY_REVISIONS")
    seen: dict[str, _Revision] = {}
    future = False
    for fixture in evidence.revisions:
        check()
        if not isinstance(fixture, FixtureRevision) or not isinstance(fixture.content, bytes):
            raise _EvidenceError("INVALID_EVIDENCE")
        if len(fixture.content) > MAX_SOURCE_BYTES:
            raise _EvidenceError("SOURCE_TOO_LARGE")
        digest = _sha(fixture.content)
        first, verified = _utc(fixture.first_received_at), _utc(fixture.verified_at)
        if first > verified:
            raise _EvidenceError("INVALID_RECEIPT")
        if verified > cutoff:
            future = True
            continue
        if digest in seen:
            first = min(first, seen[digest].first_received_at)
            verified = max(verified, seen[digest].verified_at)
        seen[digest] = _Revision(fixture.content, digest, first, verified)
    if not seen:
        raise _EvidenceError("EVIDENCE_AFTER_CUTOFF" if future else "MISSING_EVIDENCE")
    revisions = sorted(seen.values(), key=lambda item: item.first_received_at)
    if len({revision.first_received_at for revision in revisions}) != len(revisions):
        raise _EvidenceError("AMBIGUOUS_REVISION_ORDER")
    return revisions


def _empty_calendar() -> dict:
    return {
        "calendar_revision": None, "publication_sessions": [],
        "calendar_first_received_at": None, "calendar_verified_at": None,
    }


def _publication_calendar(source_id: str, evidence: FixtureEvidence, cutoff: datetime) -> dict:
    revision, sessions = evidence.calendar_revision, evidence.publication_sessions
    first, verified = evidence.calendar_first_received_at, evidence.calendar_verified_at
    if not isinstance(sessions, tuple) or len(sessions) > MAX_SESSIONS:
        raise _EvidenceError("INVALID_PUBLICATION_CALENDAR")
    if revision is None and not sessions and first is None and verified is None:
        return _empty_calendar()
    if (source_id != _TREASURY or not isinstance(revision, str)
            or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,80}", revision) or not sessions):
        raise _EvidenceError("INVALID_PUBLICATION_CALENDAR")
    if (any(not isinstance(session, date) or isinstance(session, datetime) for session in sessions)
            or tuple(sorted(set(sessions))) != sessions):
        raise _EvidenceError("INVALID_PUBLICATION_CALENDAR")
    if first is None or verified is None:
        return _empty_calendar()
    try:
        first, verified = _utc(first), _utc(verified)
    except (OverflowError, _EvidenceError) as exc:
        raise _EvidenceError("INVALID_PUBLICATION_CALENDAR") from exc
    if first > verified:
        raise _EvidenceError("INVALID_PUBLICATION_CALENDAR")
    if verified > cutoff:
        return _empty_calendar()
    return {
        "calendar_revision": revision, "publication_sessions": [d.isoformat() for d in sessions],
        "calendar_first_received_at": first.isoformat(),
        "calendar_verified_at": verified.isoformat(),
    }


def _record(row: dict, capability: dict, revision: _Revision) -> dict:
    row = dict(row)
    if not row.get("event_id") and "event_kind" in row:
        # This is an occurrence key scoped to this document, never a match
        # across changed calendars.
        row["event_id"] = "fomc-revision:" + _sha(_encode([revision.content_sha256, row]))
    identity = row.get("event_id") or row["observed_on"]
    return {
        **row,
        **revision.receipt(),
        "record_id": "macro-" + _sha(_encode([capability["source_id"], identity,
                                             revision.content_sha256, row])),
        "published_at": None,
        **{key: capability[key] for key in ("source_id", "source_url", "adapter_revision")},
    }


def _event_values(row: dict) -> tuple:
    return tuple(row[key] for key in _EVENT_FIELDS)


def _original(row: dict) -> dict:
    return {key: row[key] for key in (*_EVENT_FIELDS, "content_sha256", "first_received_at",
                                    "verified_at", "record_id", "published_at")}


def _bls_order(old: dict, new: dict) -> int:
    """Return +1 for an authoritative successor, -1 for older, 0 if unordered."""
    if old["sequence"] is None or new["sequence"] is None:
        return 0
    if old["sequence"] != new["sequence"]:
        return 1 if new["sequence"] > old["sequence"] else -1
    old_at, new_at = old["revision_at"], new["revision_at"]
    if old_at and new_at and old_at != new_at and old["revision_basis"] == new["revision_basis"]:
        return 1 if new_at > old_at else -1
    return 0


def _schedule_version(old: dict, new: dict, *, same_revision: bool) -> dict:
    changed = _event_values(old) != _event_values(new) or old["status"] != new["status"]
    old_kind, new_kind = old["event_kind"], new["event_kind"]
    if old_kind and new_kind and old_kind != new_kind:
        return dict(old, status="CONFLICT", conflicting=_original(new))
    bls = (new_kind or old_kind) != "FOMC"
    order = _bls_order(old, new) if bls else (0 if same_revision else 1)
    if order < 0:
        return old
    if not order and (changed or new["status"] == "CONFLICT" or old["status"] == "CONFLICT"):
        return dict(old, status="CONFLICT", conflicting=_original(new))
    result = dict(new, event_kind=new_kind or old_kind)
    if new["status"] == "CONFLICT":
        result["conflicting"] = _original(old)
    if old.get("original") is not None:
        result["original"] = old["original"]
    elif changed and old.get("date") and old["status"] == "SCHEDULED":
        result["original"] = _original(old)
    return result


def _merge_official_schedules(versions: list[_AcceptedRevision], check: Callable) -> list[dict]:
    effective: dict[str, dict] = {}
    present: set[str] = set()
    for version in versions:
        seen: set[str] = set()
        for row in version.records:
            check()
            if row.get("identity_scope") != "OFFICIAL":
                continue
            key = row["event_id"]
            old = effective.get(key)
            effective[key] = (
                _schedule_version(old, row, same_revision=key in seen) if old else row
            )
            seen.add(key)
        # A cancellation message only speaks for the UIDs it contains.
        present = seen if version.complete_schedule else present | seen
    # Disappearance from a full calendar is not a cancellation.
    return [
        dict(row, status="CONFLICT") if key not in present and row["status"] == "SCHEDULED" else row
        for key, row in effective.items() if row["event_kind"] is not None
    ]


def _ambiguous_fomc_changes(seen: dict, current: set, previous: set,
                            check: Callable) -> set[tuple]:
    missing = [seen[key] for key in previous - current if key in seen]
    missing_years = {row["meeting_year"] for row in missing}
    missing_days = sorted(date.fromisoformat(row["date"]).toordinal() for row in missing)
    ambiguous = set()
    for occurrence in (current - previous) & seen.keys():
        check()
        row = seen[occurrence]
        day = date.fromisoformat(row["date"]).toordinal()
        # A nearby date can be an edit even when the meeting heading changes years.
        index = bisect_left(missing_days, day - _UPCOMING_DAYS)
        if (row["meeting_year"] in missing_years
                or (index < len(missing_days) and missing_days[index] <= day + _UPCOMING_DAYS)):
            ambiguous.add(occurrence)
    return ambiguous


def _unmatched_fomc(versions: list[list[dict]], check: Callable) -> list[dict]:
    def key(row):
        return (row["meeting_start_date"], row["meeting_end_date"], row["date"])

    seen: dict[tuple, dict] = {}
    current: set[tuple] = set()
    ambiguous: set[tuple] = set()
    for rows in versions:
        previous_keys = current
        current = set()
        for row in rows:
            check()
            occurrence = key(row)
            if row["identity_scope"] != "REVISION":
                current.add(occurrence)
                seen.pop(occurrence, None)
                ambiguous.discard(occurrence)
                continue
            previous = seen.get(occurrence)
            seen[occurrence] = (dict(row, status="CONFLICT")
                                if occurrence in current and previous
                                and previous["status"] != row["status"] else row)
            current.add(occurrence)
        ambiguous.update(_ambiguous_fomc_changes(seen, current, previous_keys, check))
    missing = set(seen).difference(current)
    return [dict(row, status="CONFLICT") if occurrence in missing or occurrence in ambiguous
            else row for occurrence, row in seen.items()]


def _parse_revision(capability: dict, revision: _Revision, cutoff: datetime,
                    eastern: ZoneInfo, check: Callable) -> tuple[list[dict], bool, bool]:
    source_id = capability["source_id"]
    text = revision.content.decode("utf-8-sig")
    if source_id == _BLS:
        return _parse_bls(text, eastern, revision.first_received_at, check)
    root = _markup(text, check)
    if source_id == _TREASURY:
        received_on = revision.first_received_at.astimezone(eastern).date()
        rows, partial = _parse_yields(root, received_on, check)
    elif source_id == _TARGET:
        rows, partial = _parse_target(root, cutoff.astimezone(eastern).date(), check)
    else:
        rows, partial = _parse_fomc(root, check)
    return rows, partial, True


# pylint: disable-next=too-many-locals
def _usable_revisions(revisions: list[_Revision], capability: dict, cutoff: datetime,
                      eastern: ZoneInfo, check: Callable) -> tuple[list[_AcceptedRevision], bool]:
    accepted = []
    partial = False
    latest_observed: dict[str, str] = {}
    source_id = capability["source_id"]
    for revision in revisions:
        check()
        try:
            rows, incomplete, complete_schedule = _parse_revision(
                capability, revision, cutoff, eastern, check,
            )
        except (UnicodeError, _EvidenceError) as exc:
            if str(exc) == "DEADLINE_EXCEEDED":
                raise
            partial = True
            continue
        if not rows and source_id == _TREASURY:
            partial = True
            continue
        if rows and source_id in {_TREASURY, _TARGET}:
            latest = max(row["observed_on"] for row in rows)
            period = latest[:4] if source_id == _TREASURY else _TARGET
            if latest < latest_observed.get(period, ""):
                partial = True
                continue
            latest_observed[period] = max(latest, latest_observed.get(period, ""))
        partial |= incomplete
        records = []
        for row in rows:
            check()
            records.append(_record(row, capability, revision))
        accepted.append(_AcceptedRevision(revision, records, complete_schedule))
    if not accepted:
        raise _EvidenceError("INVALID_SOURCE")
    return accepted, partial


def _prioritize_schedules(records: list[dict], cutoff: datetime, local_day: date,
                          check: Callable) -> list[dict]:
    best: dict[str, tuple[tuple, dict]] = {}
    remaining = []
    for row in records:
        check()
        day = date.fromisoformat(row["date"]) if row["date"] else None
        start = parse_exact_iso_instant(row["starts_at"]) if row["starts_at"] else None
        if (day is not None and 0 <= (day - local_day).days <= _UPCOMING_DAYS
                and row["status"] == "SCHEDULED" and (start is None or start > cutoff)):
            order = (0, day.toordinal(), start or cutoff, row["event_id"])
            kind = row["event_kind"]
            previous = best.get(kind)
            if previous is None or order < previous[0]:
                if previous is not None:
                    remaining.append(previous)
                best[kind] = (order, row)
            else:
                remaining.append((order, row))
        else:
            # Keep ineligible evidence for diagnostics, after upcoming candidates.
            if day is not None and day >= local_day:
                order = (1, day.toordinal(), start or cutoff, row["event_id"])
            else:
                order = (2, -day.toordinal() if day else 0, start or cutoff, row["event_id"])
            remaining.append((order, row))
    return [row for _, row in sorted(best.values(), key=lambda item: item[0])] + [
        row for _, row in sorted(remaining, key=lambda item: item[0])
    ]


def _select_records(source_id: str, versions: list[_AcceptedRevision], cutoff: datetime,
                    local_day: date, check: Callable) -> list[dict]:
    if source_id == _TREASURY:
        by_year = {}
        for version in versions:
            rows = version.records
            by_year[rows[0]["observed_on"][:4]] = rows
        return sorted((row for rows in by_year.values() for row in rows
                       if row["observed_on"] <= local_day.isoformat()),
                      key=lambda row: row["observed_on"], reverse=True)
    if source_id == _TARGET:
        return versions[-1].records
    records = _merge_official_schedules(versions, check)
    if source_id == _FOMC:
        records.extend(_unmatched_fomc([version.records for version in versions], check))
    return _prioritize_schedules(records, cutoff, local_day, check)


def _bound_records(result: dict, rows: list[dict], *, partial: bool) -> None:
    # Four single-source snapshots fit below the 64 KiB aggregate budget,
    # with room for the caller's envelope. Report truncation separately from
    # the health of the observations that were actually retained.
    result["records_truncated"] = len(rows) > MAX_RECORDS
    result["records"] = rows[:MAX_RECORDS]
    result["available"] = bool(result["records"])
    result["availability"] = "PARTIAL" if partial else "AVAILABLE"
    if not result["available"]:
        result["availability"] = "MISSING"
    while result["records"] and len(_encode(result)) > MAX_SNAPSHOT_BYTES:
        result["records"].pop()
        result["records_truncated"] = True
    if not result["records"]:
        result.update(available=False, availability="MISSING", error_code="NO_USABLE_RECORDS")


def _snapshot_result(source_id: str, capability: dict) -> dict:
    return {
        **{key: capability[key] for key in ("schema_version", "source_id", "source_url",
                                           "adapter_revision")},
        "available": False,
        "availability": "UNSUPPORTED",
        "freshness": "UNKNOWN",
        "refresh_outcome": "NOT_REQUESTED",
        "error_code": "LIVE_ACQUISITION_UNSUPPORTED" if source_id in _SOURCES
        else "UNSUPPORTED_SOURCE",
        "content_sha256": None,
        "first_received_at": None,
        "verified_at": None,
        "records": [],
        "records_truncated": False,
        **_empty_calendar(),
    }


# pylint: disable-next=too-many-arguments,too-many-locals
def read_macro_source_snapshot(
    source_id: str, *, fetch_mode: str, acquisition_started_at: datetime,
    deadline: float, fetch_allowed: bool, evidence: FixtureEvidence | None = None,
) -> dict:
    """Normalize injected retained evidence, or return an explicit unsupported result.

    `deadline` is absolute monotonic time, additionally capped at three seconds
    per source. `acquisition_started_at` is the retained-evidence cutoff: later
    receipts cannot influence the result. `fetch_allowed` never enables I/O.
    Evidence returned for `fetch_latest` is retained fallback, not a refresh.
    Treasury calendar coverage is exposed only with both admitted UTC receipts.
    """
    capability = macro_source_capability(source_id)
    result = _snapshot_result(source_id, capability)
    if evidence is None or not capability["fixture_only"]:
        return result
    try:
        if (fetch_mode not in _MODES or not isinstance(fetch_allowed, bool)
                or not isinstance(deadline, (int, float)) or isinstance(deadline, bool)
                or not math.isfinite(deadline)):
            raise _EvidenceError("INVALID_REQUEST")
        deadline = min(deadline, time.monotonic() + MAX_SOURCE_SECONDS)

        def check():
            _deadline_check(deadline)

        check()
        cutoff = _utc(acquisition_started_at)
        revisions = _revisions(evidence, cutoff, check)
        calendar = _publication_calendar(source_id, evidence, cutoff)
        eastern = ZoneInfo("America/New_York")
        versions, partial = _usable_revisions(revisions, capability, cutoff, eastern, check)
        local_day = cutoff.astimezone(eastern).date()
        rows = _select_records(source_id, versions, cutoff, local_day, check)
        check()
    except (OverflowError, ZoneInfoNotFoundError, _EvidenceError) as exc:
        return dict(result, availability="MISSING",
                    error_code=str(exc) if isinstance(exc, _EvidenceError) else "INVALID_SOURCE")
    forced = fetch_mode == "fetch_latest"
    result.update(
        **versions[-1].revision.receipt(), **calendar,
        refresh_outcome="NOT_PERMITTED" if forced else "REUSED",
        error_code="LIVE_ACQUISITION_UNSUPPORTED" if forced else None,
    )
    _bound_records(result, rows,
                   partial=partial or any(row.get("status") == "CONFLICT" for row in rows))
    if time.monotonic() >= deadline:
        return dict(_snapshot_result(source_id, capability), availability="MISSING",
                    error_code="DEADLINE_EXCEEDED")
    return result
