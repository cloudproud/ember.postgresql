#!/usr/bin/env python3
"""Checks an adapter's events against the operation standard (docs/contract.md, "Operation standard").

    operations.py cases RESULTS.json    one object, case name of vectors/operations.json -> event, null or "unsupported"
    operations.py events EVENTS.jsonl   one event per line, `-` for standard input

Events are canonical protojson (`ember.v1.Event`); snake_case names and fields at their defaults are read too. Output
never shows a value of an event, only its position or case, the rule and the names involved. Exits 1 when a rule is
broken and 2 when the input cannot be read. Needs only Python 3.9.
"""
import argparse
import json
import re
import sys
from pathlib import Path

GOLDEN = Path(__file__).resolve().parent.parent / "vectors" / "operations.json"

# The rows of docs/contract.md, "Operations".
ROWS = {
    "http": [("method", "route")],
    "trace": [("method", "route"), ("job",)],
    "db": [("command", "table"), ("command",)],
    "db_session": [("event",)],
    "php": [("function",)],
}
# Keys renamed since runtime v0.7.0: the platform reads the old name, an adapter must send the current one.
OLD_KEYS = {("db", "verb"): "command"}
METHODS = {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CONNECT", "TRACE"}
TEMPLATE = re.compile(r"/[A-Za-z0-9_./{}:*$\[\]-]{0,127}")
UNMATCHED = "/{unmatched}"
REDACTED = "[redacted]"  # what a producer seals in place of a secret or redacted value
HTTP_PARTS = {"path", "query", "header", "body", "response"}
SQL = ("ENCODING_MYSQL", "ENCODING_POSTGRESQL")


def field(message, name, default=""):
    """A protojson field by its lowerCamelCase name, else by its proto name; null and absent are the default."""
    value = message.get(name)
    if value is None:
        value = message.get(re.sub("[A-Z]", lambda c: "_" + c[0].lower(), name))
    return default if value is None else value


def decimal(value):
    return isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", value) is not None


def pairs(message, name):
    """The (key, value) pairs of a repeated KeyValue."""
    return [(field(p, "key"), field(p, "value")) for p in field(message, name, [])]


def check_operation(source, operation):
    """The broken rules of an operation's pairs, as (rule, detail)."""
    if any(not isinstance(k, str) or not isinstance(v, str) for k, v in operation):
        return [("operation.type", "keys and values are strings")]
    keys = [k for k, _ in operation]
    if "" in [v for _, v in operation]:
        return [("operation.empty", "a value is empty: leave the pair out")]
    rows = ROWS.get(source)
    if rows is None:
        if not 1 <= len(keys) <= 8 or len(set(keys)) < len(keys) or not all(
                re.fullmatch(r"[a-z0-9_-]{1,64}", k) for k in keys):
            return [("operation.keys", "1-8 distinct keys of [a-z0-9_-]{1,64}")]
        last = None
    else:
        renamed = [OLD_KEYS.get((source, k), k) for k in keys]
        if renamed != keys and any(sorted(r) == sorted(renamed) for r in rows):
            return [("operation.old_key", "send " + ", ".join(sorted(set(renamed) - set(keys))) + " instead")]
        row = next((r for r in rows if sorted(r) == sorted(keys)), None)
        if row is None:
            return [("operation.keys", "exactly " + " or ".join(" and ".join(r) for r in rows))]
        last = row[-1]
    if any(" " in v for k, v in operation if k != last):
        return [("operation.space", "a space in a value that must not have one")]
    return []


def check_http(event, operation, structural, types):
    found = []
    method, route = operation["method"], operation["route"]
    if method != method.upper():
        found.append(("http.method", "must be uppercase"))
    if not route.startswith("/"):
        found.append(("http.route", "must start with /"))
    parts = {field(p, "name"): p for p in field(event, "parts", [])}
    if unknown := sorted(set(parts) - HTTP_PARTS):
        found.append(("http.parts", "the HTTP mapping has no part " + ", ".join(unknown)))
    for name, part in parts.items():
        if (field(part, "origin") == "ORIGIN_SERVICE") != (name == "response"):
            found.append(("http.origin", f"{name}: only response is ORIGIN_SERVICE"))
        if bool(field(part, "sourceWide", False)) != (name == "header"):
            found.append(("http.source_wide", f"{name}: only header is source-wide"))
        if name in HTTP_PARTS - {"body"} and field(part, "encoding") != "ENCODING_PAIRS":
            found.append(("http.encoding", f"{name}: must be ENCODING_PAIRS"))

    response = pairs(parts.get("response", {}), "pairs")
    values = dict(response)
    if sorted(k for k, _ in response) != ["size", "status"] or not all(decimal(v) for v in values.values()) \
            or not 100 <= int(values["status"]) <= 599:
        found.append(("http.response", "must hold status (100-599) and size once each, in decimal"))
    else:
        status, unmatched = values["status"], bool(field(event, "unmatched", False))
        if unmatched and status not in ("404", "405"):
            found.append(("http.unmatched", "only a 404 or 405 is unmatched"))
        if route == UNMATCHED and not unmatched:
            found.append(("http.unmatched", f"{UNMATCHED} is the route of an unmatched event"))

    if any(k in ("authorization", "cookie") and not decimal(v) for k, v in pairs(parts.get("header", {}), "pairs")):
        found.append(("http.credentials", "authorization and cookie values must be their length"))
    if structural:
        sent = [n for n in ("clientAddress", "principal", "actor") if field(event, n)]
        sent += ["header"] if "header" in parts else []
        sent += ["body data"] if field(parts.get("body", {}), "data") else []
        sent += [n for n in ("path", "query") if any(v not in types and v != REDACTED for _, v in pairs(parts.get(n, {}), "pairs"))]
        if sent:
            found.append(("http.structural", "must send no value of " + ", ".join(sent)))
    return found


def check_event(event, structural=False, types=()):
    """The broken rules of one event, as (rule, detail)."""
    if not isinstance(event, dict):
        return [("event", "must be an object")]
    source = field(event, "source")
    if not isinstance(source, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", source):
        return [("source", "must be 1-64 of [A-Za-z0-9_-]")]
    if field(event, "operationText"):
        return [("operation.text", "must be pairs, not text")]
    found = []
    names = [field(p, "name") for p in field(event, "parts", [])]
    if len(names) > 16 or len(set(names)) < len(names) or not all(
            re.fullmatch(r"[a-z0-9_-]{1,64}", n) and n != "operation" for n in names):
        found.append(("parts", "at most 16, with distinct names of [a-z0-9_-]{1,64} other than operation"))
    trace, span, request = (field(event, n) for n in ("traceId", "spanId", "request"))
    for name, value, digits in (("traceId", trace, 32), ("spanId", span, 16), ("request", request, 32)):
        if value and (not re.fullmatch(f"[0-9a-f]{{{digits}}}", value) or not value.strip("0")):
            found.append(("ids", f"{name}: must be {digits} lowercase hex digits, not all zero"))
    if span and not trace and source != "trace":
        found.append(("ids", "spanId needs a traceId"))

    operation = pairs(event, "operation")
    if not operation and source == "db" and any(
            field(p, "encoding") in SQL and field(p, "data") for p in field(event, "parts", [])):
        return found  # the statement names it
    broken = check_operation(source, operation)
    found += broken
    if source == "http" and not broken:
        found += check_http(event, dict(operation), structural, types)
    return found


def check_proposed(event):
    """What the proposed 2.0 would change about a valid event, as (rule, detail)."""
    if field(event, "source") != "http":
        return []
    operation = dict(pairs(event, "operation"))
    parts = {field(p, "name"): p for p in field(event, "parts", [])}
    status = dict(pairs(parts["response"], "pairs"))["status"]
    unmatched = bool(field(event, "unmatched", False))
    found = []
    if operation["method"] not in METHODS | {"_OTHER"}:
        found.append(("proposed.method", "would be _OTHER"))
    if not TEMPLATE.fullmatch(operation["route"]):
        found.append(("proposed.route", "would be 1-128 of the characters `trace` accepts"))
    if status == "405" and not unmatched:
        found.append(("proposed.405", "would be unmatched; with a known route it already must be"))
    if status == "404" and unmatched and operation["route"] != UNMATCHED:
        found.append(("proposed.unmatched", f"route would be {UNMATCHED}"))
    return found


def outcome(event):
    """What a case compares: the operation in any order, parameters written `{name}` whatever the framework's syntax,
    and whether it is unmatched; None without an event."""
    if event is None:
        return None
    operation = [(k, re.sub(r":(\w+)|\[(\w+)\]", lambda m: "{" + (m[1] or m[2]) + "}", v)) for k, v in pairs(event, "operation")]
    return sorted(operation), bool(field(event, "unmatched", False))


def response_status(event):
    for part in field(event, "parts", []):
        if field(part, "name") == "response":
            return dict(pairs(part, "pairs")).get("status")


def check_case(case, result, structural=False, types=()):
    """The broken rules of an adapter's event for `case`."""
    if result is not None and (found := check_event(result, structural, types)):
        return found
    accepted = [outcome(e) for e in case["accept"]]
    if outcome(result) not in accepted:
        return [("case", "no event, but one is due" if result is None else
                 "an event, but none is due" if accepted == [None] else "another operation or unmatched")]
    if result is not None and response_status(result) != str(case["status"]):
        return [("case", f"the status must be {case['status']}")]
    return []


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("what", choices=["cases", "events"])
    parser.add_argument("file")
    parser.add_argument("--capture", choices=["full", "structural"], default="full")
    parser.add_argument("--proposed", action="store_true", help="also list what the proposed 2.0 would change")
    args = parser.parse_args()
    structural = args.capture == "structural"
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    types = golden["types"]

    checked = []  # (label, event or None, broken rules)
    unsupported = 0
    with sys.stdin if args.file == "-" else open(args.file, encoding="utf-8") as file:
        if args.what == "events":
            seen = set()
            for number, line in enumerate(file, 1):
                if not line.strip():
                    continue
                event = json.loads(line)
                found = check_event(event, structural, types)
                if isinstance(event, dict):
                    key = field(event, "id")
                    if not key or key in seen:
                        found.append(("id", "is missing or repeated"))
                    seen.add(key)
                checked.append((f"line {number}", event, found))
        else:
            results = json.load(file)
            cases = {c["name"]: c for c in golden["cases"]}
            for name in results.keys() - cases.keys():
                checked.append((name, None, [("case", "is not in the golden examples")]))
            for name, case in cases.items():
                if name not in results:
                    checked.append((name, None, [("case", "has no result")]))
                elif results[name] == "unsupported":
                    unsupported += 1
                else:
                    checked.append((name, results[name], check_case(case, results[name], structural, types)))

    failed = sum(bool(found) for _, _, found in checked)
    for label, event, found in checked:
        if args.proposed and event is not None and not found:
            found = check_proposed(event)
        for rule, detail in found:
            print(f"{label}: {rule}: {detail}")
    print(f"operation standard {golden['standard']}: {len(checked) - failed} passed, {failed} failed, "
          f"{unsupported} unsupported")
    if not checked:
        sys.exit("nothing was checked")
    return 1 if failed else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, AttributeError, TypeError, KeyError) as error:
        # The input's own text could be a client's: name the kind of failure only.
        print(f"cannot read the input: {type(error).__name__}", file=sys.stderr)
        sys.exit(2)
