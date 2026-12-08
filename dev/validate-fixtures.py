#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Validate conformance fixtures against schemas and surface-specific rules.

Each cases.json is validated against the base structural schema and its surface
schema, when present; case ids must be unique within a surface.
"""

import glob
import hashlib
import json
import os
import re
import struct
import sys
import uuid
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import jsonschema

HERE = os.path.dirname(os.path.abspath(__file__))
SCHEMA_DIR = os.path.join(HERE, "schema")
SPEC_ROOTS = ("table-spec", "rest-spec")


def _load_schema(name):
    with open(os.path.join(SCHEMA_DIR, name), encoding="utf-8") as fh:
        return json.load(fh)


def _rel(path):
    return path.replace(os.sep, "/")


def _surface_key(relpath):
    """Name a surface by its spec root and the first directory under it."""
    parts = _rel(relpath).split("/")
    for index, part in enumerate(parts[:-2]):
        if part in SPEC_ROOTS:
            return f"{part}/{parts[index + 1]}"
    return parts[0]


def _is_types_surface(path):
    p = _rel(path)
    return "/table-spec/types/" in p or p.startswith("table-spec/types/")


def _is_partition_transforms_surface(path):
    p = _rel(path)
    return "/table-spec/partition-transforms/" in p or p.startswith(
        "table-spec/partition-transforms/"
    )


IDENTITY_TYPES = {
    "unknown",
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "decimal",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "timestamp_ns",
    "timestamptz_ns",
    "string",
    "uuid",
    "fixed",
    "binary",
}
BUCKET_TYPES = {
    "int",
    "long",
    "decimal",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "timestamp_ns",
    "timestamptz_ns",
    "string",
    "uuid",
    "fixed",
    "binary",
}
TRUNCATE_TYPES = {"int", "long", "decimal", "string", "binary"}
DATE_TRANSFORM_TYPES = {
    "date",
    "timestamp",
    "timestamptz",
    "timestamp_ns",
    "timestamptz_ns",
}
HOUR_TYPES = {"timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"}
VOID_TYPES = IDENTITY_TYPES | {"geometry", "geography"}


def _type_family(type_name):
    if not isinstance(type_name, str):
        return None
    if type_name.startswith("decimal("):
        return "decimal"
    if type_name.startswith("fixed["):
        return "fixed"
    if type_name.startswith("geometry("):
        return "geometry"
    if type_name.startswith("geography("):
        return "geography"
    return type_name


def _transform_family(transform):
    if not isinstance(transform, str):
        return None
    if transform.startswith("bucket["):
        return "bucket"
    if transform.startswith("truncate["):
        return "truncate"
    return transform


def _json_scalar_equal(left, right):
    return type(left) is type(right) and left == right


def _partition_transform_errors(path, doc, check_values=True):
    errors = []
    cases = doc.get("cases") if isinstance(doc, dict) else None
    if not isinstance(cases, list):
        return errors

    allowed_sources = {
        "identity": IDENTITY_TYPES,
        "bucket": BUCKET_TYPES,
        "truncate": TRUNCATE_TYPES,
        "year": DATE_TRANSFORM_TYPES,
        "month": DATE_TRANSFORM_TYPES,
        "day": DATE_TRANSFORM_TYPES,
        "hour": HOUR_TYPES,
        "void": VOID_TYPES,
    }

    for index, case in enumerate(cases):
        if not isinstance(case, dict):
            continue
        input_value = case.get("input")
        decoded = case.get("decoded")
        if not isinstance(input_value, dict) or not isinstance(decoded, dict):
            continue

        transform = input_value.get("transform")
        source_type = input_value.get("source_type")
        values = input_value.get("values")
        result_types = decoded.get("result_types")
        expected = decoded.get("values")
        transform_family = _transform_family(transform)
        source_family = _type_family(source_type)
        label = f"{path}: cases/{index}"

        permitted = allowed_sources.get(transform_family)
        if permitted is None:
            errors.append(f"{label}: unknown transform '{transform}'")
        elif source_family not in permitted:
            errors.append(
                f"{label}: transform '{transform}' does not support source type "
                f"'{source_type}'"
            )

        if isinstance(values, list) and isinstance(expected, list):
            if len(values) != len(expected):
                errors.append(
                    f"{label}: input.values and decoded.values must have equal lengths"
                )
            if None not in values:
                errors.append(f"{label}: input.values must include null")
            for value_index, (value, output) in enumerate(zip(values, expected)):
                if value is None and output is not None:
                    errors.append(
                        f"{label}: decoded.values/{value_index} must be null for a "
                        "null input"
                    )
                if transform_family == "void" and output is not None:
                    errors.append(
                        f"{label}: decoded.values/{value_index} must be null for void"
                    )
                if transform_family == "identity" and not _json_scalar_equal(
                    value, output
                ):
                    errors.append(
                        f"{label}: decoded.values/{value_index} must equal its "
                        "identity input"
                    )

        required_result_types = None
        if transform_family in {"bucket", "year", "month", "hour"}:
            required_result_types = {"int"}
        elif transform_family == "day":
            required_result_types = {"date"}
        elif transform_family in {"identity", "truncate"} and isinstance(
            source_type, str
        ):
            required_result_types = {source_type}
        elif transform_family == "void" and isinstance(source_type, str):
            required_result_types = {source_type, "int"}

        if (
            required_result_types is not None
            and isinstance(result_types, list)
            and all(isinstance(result_type, str) for result_type in result_types)
        ):
            if set(result_types) != required_result_types:
                errors.append(
                    f"{label}: decoded.result_types must be exactly "
                    f"{sorted(required_result_types)}"
                )

    if check_values and not errors:
        errors.extend(_computed_value_errors(path, doc))

    return errors


EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
TIMESTAMP = re.compile(
    r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)?$"
)
MASK = 0xFFFFFFFF


def murmur3_x86_32(data):
    """MurmurHash3 x86 32-bit with seed 0, returned as an unsigned integer."""
    h = 0
    for offset in range(0, len(data) // 4 * 4, 4):
        k = int.from_bytes(data[offset : offset + 4], "little")
        k = (k * 0xCC9E2D51) & MASK
        k = ((k << 15) | (k >> 17)) & MASK
        k = (k * 0x1B873593) & MASK
        h ^= k
        h = ((h << 13) | (h >> 19)) & MASK
        h = (h * 5 + 0xE6546B64) & MASK

    tail = data[len(data) // 4 * 4 :]
    if tail:
        k = int.from_bytes(tail, "little")
        k = (k * 0xCC9E2D51) & MASK
        k = ((k << 15) | (k >> 17)) & MASK
        k = (k * 0x1B873593) & MASK
        h ^= k

    h ^= len(data)
    h ^= h >> 16
    h = (h * 0x85EBCA6B) & MASK
    h ^= h >> 13
    h = (h * 0xC2B2AE35) & MASK
    return (h ^ (h >> 16)) & MASK


def epoch_nanos(value):
    """Exact nanoseconds from the Unix epoch; a value without a zone is read as UTC."""
    match = TIMESTAMP.fullmatch(value)
    if not match:
        raise ValueError(f"invalid timestamp: {value}")
    base, fraction, zone = match.groups()
    instant = datetime.fromisoformat(base + ("+00:00" if zone == "Z" else zone or ""))
    instant = instant.astimezone(timezone.utc) if zone else instant.replace(tzinfo=timezone.utc)
    delta = instant - EPOCH
    seconds = delta.days * 86400 + delta.seconds
    digits = (fraction or "").ljust(9, "0")
    return seconds * 1_000_000_000 + int(digits or "0")


def epoch_units(value, nanos=False):
    nanoseconds = epoch_nanos(value)
    if nanos and nanoseconds < 0 and nanoseconds % 1000:
        raise ValueError("negative nanoseconds between microseconds need a spec rounding rule")
    return nanoseconds // 1000


def decimal_bytes(value):
    decimal = Decimal(value)
    digits = decimal.as_tuple()
    unscaled = int("".join(map(str, digits.digits)))
    if digits.sign:
        unscaled = -unscaled
    length = 1
    while not -(1 << (length * 8 - 1)) <= unscaled < (1 << (length * 8 - 1)):
        length += 1
    return unscaled.to_bytes(length, "big", signed=True)


def parse_decimal(source_type, value):
    """Return (precision, scale, unscaled) for a scale-preserving decimal string."""
    precision, scale = map(
        int, re.fullmatch(r"decimal\((\d+), (\d+)\)", source_type).groups()
    )
    decimal_pattern = (
        r"-?(0|[1-9][0-9]*)"
        + (r"\.[0-9]{" + str(scale) + r"}" if scale else "")
    )
    if not isinstance(value, str) or not re.fullmatch(decimal_pattern, value):
        raise ValueError("decimal must be a scale-preserving string")
    decimal = Decimal(value)
    if len(decimal.as_tuple().digits) > precision:
        raise ValueError(f"decimal must fit precision {precision} and scale {scale}")
    return precision, scale, int(value.replace(".", ""))


def format_decimal(unscaled, scale):
    sign = "-" if unscaled < 0 else ""
    digits = str(abs(unscaled)).rjust(scale + 1, "0")
    if not scale:
        return sign + digits
    return f"{sign}{digits[:-scale]}.{digits[-scale:]}"


def encode_for_hash(source_type, value):
    if source_type == "int":
        if type(value) is not int or not -(1 << 31) <= value < (1 << 31):
            raise ValueError("int must be a 32-bit JSON integer")
        return struct.pack("<q", int(value))
    if source_type == "long":
        if not isinstance(value, str) or not re.fullmatch(r"-?(0|[1-9][0-9]*)", value):
            raise ValueError("long must be a decimal string")
        return struct.pack("<q", int(value))
    if source_type.startswith("decimal("):
        parse_decimal(source_type, value)
        return decimal_bytes(value)
    if source_type == "date":
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ValueError("date must use YYYY-MM-DD")
        days = (date.fromisoformat(value) - date(1970, 1, 1)).days
        return struct.pack("<q", days)
    if source_type == "time":
        if not isinstance(value, str) or not re.fullmatch(
            r"\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?", value
        ):
            raise ValueError("time must use ISO local time")
        clock = time.fromisoformat(value)
        micros = ((clock.hour * 60 + clock.minute) * 60 + clock.second) * 1_000_000
        return struct.pack("<q", micros + clock.microsecond)
    if source_type in ("timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"):
        if not isinstance(value, str):
            raise ValueError("timestamp must be an ISO string")
        match = TIMESTAMP.fullmatch(value)
        if not match or bool(match[3]) != source_type.startswith("timestamptz"):
            raise ValueError("timestamp zone must match source type")
        if match[2] and len(match[2]) > (9 if source_type.endswith("_ns") else 6):
            raise ValueError("timestamp exceeds source type precision")
        return struct.pack("<q", epoch_units(value, source_type.endswith("_ns")))
    if source_type == "string":
        if not isinstance(value, str):
            raise ValueError("string must be a JSON string")
        return value.encode("utf-8")
    if source_type == "uuid":
        if not isinstance(value, str):
            raise ValueError("uuid must be canonical lowercase text")
        parsed = uuid.UUID(value)
        if str(parsed) != value:
            raise ValueError("uuid must be canonical lowercase text")
        return parsed.bytes
    if source_type == "binary" or source_type.startswith("fixed["):
        if not isinstance(value, str) or not re.fullmatch(r"(?:[0-9A-F]{2})*", value):
            raise ValueError("binary must be uppercase hexadecimal bytes")
        if source_type.startswith("fixed[") and len(value) != 2 * int(
            source_type[6:-1]
        ):
            raise ValueError("fixed value must match its declared byte length")
        return bytes.fromhex(value)
    raise ValueError(f"unsupported bucket source type: {source_type}")


def check_appendix_b_vectors():
    vectors = (
        (struct.pack("<q", 34), 2017239379),
        (struct.pack("<q", 17486), -653330422 & MASK),
        (b"iceberg", 1210000089),
    )
    for data, expected_hash in vectors:
        if murmur3_x86_32(data) != expected_hash:
            raise AssertionError("Murmur3 does not reproduce an Appendix B vector")


def bucket_value(count, source_type, value):
    return (murmur3_x86_32(encode_for_hash(source_type, value)) & 0x7FFFFFFF) % count


def truncate_value(width, source_type, value):
    """Truncate Transform Details; remainders are positive, as Python's % is for W > 0."""
    if source_type in ("int", "long"):
        if source_type == "int":
            if type(value) is not int or not -(1 << 31) <= value < (1 << 31):
                raise ValueError("int must be a 32-bit JSON integer")
            number, bits = value, 32
        else:
            if not isinstance(value, str) or not re.fullmatch(r"-?(0|[1-9][0-9]*)", value):
                raise ValueError("long must be a decimal string")
            number, bits = int(value), 64
            if not -(1 << 63) <= number < (1 << 63):
                raise ValueError("long must fit 64 bits")
        truncated = number - number % width
        if truncated < -(1 << (bits - 1)):
            raise ValueError("the specification does not settle integer overflow")
        return truncated if source_type == "int" else str(truncated)
    if source_type.startswith("decimal("):
        precision, scale, unscaled = parse_decimal(source_type, value)
        truncated = unscaled - unscaled % width
        if len(str(abs(truncated))) > precision:
            raise ValueError("the specification does not settle decimal overflow")
        return format_decimal(truncated, scale)
    if source_type == "string":
        if not isinstance(value, str):
            raise ValueError("string must be a JSON string")
        if any(0xD800 <= ord(char) <= 0xDFFF for char in value):
            raise ValueError("string must hold Unicode scalar values")
        return value[:width]
    if source_type == "binary":
        if not isinstance(value, str) or not re.fullmatch(r"(?:[0-9A-F]{2})*", value):
            raise ValueError("binary must be uppercase hexadecimal bytes")
        return value[: 2 * width]
    raise ValueError(f"unsupported truncate source type: {source_type}")


def temporal_value(transform, source_type, value):
    """year, month, day, and hour as ordinals from the Unix epoch, rounded down."""
    if not isinstance(value, str):
        raise ValueError(f"{source_type} must be an ISO string")
    if source_type == "date":
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ValueError("date must use YYYY-MM-DD")
        day = date.fromisoformat(value)
        hours = None
    else:
        match = TIMESTAMP.fullmatch(value)
        if not match or bool(match[3]) != source_type.startswith("timestamptz"):
            raise ValueError("timestamp zone must match source type")
        if match[2] and len(match[2]) > (9 if source_type.endswith("_ns") else 6):
            raise ValueError("timestamp exceeds source type precision")
        # Floor division is unambiguous for hour and day; epoch_units refuses the
        # same negative sub-microsecond input for bucket, where the spec does not
        # say how to round to microseconds before hashing.
        nanoseconds = epoch_nanos(value)
        hours = nanoseconds // 3_600_000_000_000
        day = date(1970, 1, 1) + timedelta(days=nanoseconds // 86_400_000_000_000)
    if transform == "year":
        return day.year - 1970
    if transform == "month":
        return (day.year - 1970) * 12 + day.month - 1
    if transform == "day":
        return day.isoformat()
    if transform == "hour" and hours is not None:
        return hours
    raise ValueError(f"unsupported {transform} source type: {source_type}")


UNCHECKED = object()


def expected_value(transform, source_type, value):
    """Recompute a transform result from the spec, or UNCHECKED for a transform not recomputed."""
    bucket = re.fullmatch(r"bucket\[([1-9][0-9]*)\]", transform)
    truncate = re.fullmatch(r"truncate\[([1-9][0-9]*)\]", transform)
    if _transform_family(transform) not in ("bucket", "truncate", "year", "month", "day", "hour"):
        return UNCHECKED
    if not (bucket or truncate or transform in ("year", "month", "day", "hour")):
        raise ValueError(f"malformed transform {json.dumps(transform)}")
    if value is None:
        return None
    if bucket:
        return bucket_value(int(bucket[1]), source_type, value)
    if truncate:
        return truncate_value(int(truncate[1]), source_type, value)
    return temporal_value(transform, source_type, value)


def _computed_value_errors(path, doc):
    check_appendix_b_vectors()

    errors = []
    for case_index, case in enumerate(doc["cases"]):
        transform = case["input"]["transform"]
        source_type = case["input"]["source_type"]
        values = case["input"]["values"]
        expected = case["decoded"]["values"]
        for index, (value, wanted) in enumerate(zip(values, expected)):
            try:
                actual = expected_value(transform, source_type, value)
            except (TypeError, ValueError, OverflowError, UnicodeError, struct.error) as exc:
                errors.append(f"{path}: cases/{case_index}/input/values/{index}: {exc}")
                continue
            if actual is UNCHECKED:
                break
            if not _json_scalar_equal(actual, wanted):
                errors.append(
                    f"{path}: cases/{case_index}/decoded/values/{index}: "
                    f"expected {json.dumps(actual)}, found {json.dumps(wanted)}"
                )
    return errors


def _is_read_restrictions_surface(path):
    p = _rel(path)
    return "/rest-spec/read-restrictions/" in p or p.startswith("rest-spec/read-restrictions/")


class RestrictionFailure(Exception):
    """The spec requires the reader to fail the query."""


class Unsettled(ValueError):
    """The spec does not settle the outcome, so no case may assert one."""


class MapValue(list):
    """A decoded map: a list of (key, value) pairs compared without order."""


TIME = re.compile(r"^(\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?$")
DECIMAL_TYPE = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")
FIXED_TYPE = re.compile(r"^fixed\[([1-9][0-9]*)\]$")
TIMESTAMP_TYPES = {"timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns"}
LEFT_OUT_TYPES = {"variant", "geometry", "geography"}
MASK_KEPT = set("(),.-@")
STRING_ACTIONS = {"mask-alphanum", "show-first-4", "show-last-4"}
TRUNCATE_ACTIONS = {"truncate-to-year", "truncate-to-month"}
SHA_TYPES = {"string", "int", "long", "binary"}
KNOWN_ACTIONS = (
    STRING_ACTIONS
    | TRUNCATE_ACTIONS
    | {"mask-to-fixed-value", "replace-with-null", "sha-256-global", "sha-256-query-local"}
)


def _parse_type(node, where):
    """Read Iceberg schema JSON for one type into a tagged dict."""
    if isinstance(node, str):
        decimal = DECIMAL_TYPE.fullmatch(node)
        if decimal:
            return {"kind": "decimal", "precision": int(decimal[1]), "scale": int(decimal[2])}
        fixed = FIXED_TYPE.fullmatch(node)
        if fixed:
            return {"kind": "fixed", "length": int(fixed[1])}
        if node.startswith(("geometry", "geography")):
            return {"kind": node.split("(")[0]}
        if node in IDENTITY_TYPES | {"variant"}:
            return {"kind": node}
        raise ValueError(f"{where}: unknown type {json.dumps(node)}")
    if not isinstance(node, dict):
        raise ValueError(f"{where}: a type must be a string or an object")
    kind = node.get("type")
    if kind == "struct":
        fields = []
        for index, field in enumerate(node.get("fields", [])):
            fields.append(
                {
                    "id": field["id"],
                    "required": field["required"],
                    "type": _parse_type(field["type"], f"{where}/fields/{index}"),
                }
            )
        return {"kind": "struct", "fields": fields}
    if kind == "list":
        return {
            "kind": "list",
            "element_id": node["element-id"],
            "element_required": node["element-required"],
            "element": _parse_type(node["element"], f"{where}/element"),
        }
    if kind == "map":
        return {
            "kind": "map",
            "key_id": node["key-id"],
            "key": _parse_type(node["key"], f"{where}/key"),
            "value_id": node["value-id"],
            "value_required": node["value-required"],
            "value": _parse_type(node["value"], f"{where}/value"),
        }
    raise ValueError(f"{where}: unknown nested type {json.dumps(kind)}")


def _index_fields(struct_type):
    """Map every field id in a schema to its type, optionality, role and ancestors."""
    index = {}

    def visit(type_node, ancestors, top):
        children = []
        if type_node["kind"] == "struct":
            children = [(f["id"], f["type"], f["required"], "field") for f in type_node["fields"]]
        elif type_node["kind"] == "list":
            children = [(type_node["element_id"], type_node["element"], type_node["element_required"], "element")]
        elif type_node["kind"] == "map":
            children = [
                (type_node["key_id"], type_node["key"], True, "key"),
                (type_node["value_id"], type_node["value"], type_node["value_required"], "value"),
            ]
        for field_id, child_type, required, role in children:
            if field_id in index:
                raise ValueError(f"schema reuses field id {field_id}")
            index[field_id] = {
                "type": child_type,
                "required": required,
                "role": role,
                "ancestors": list(ancestors),
                "top": field_id if top is None else top,
            }
            visit(child_type, ancestors + [field_id], field_id if top is None else top)

    visit(struct_type, [], None)
    return index


def _decode(type_node, value, where):
    """Decode a language-neutral JSON value into a comparable Python value."""
    if value is None:
        return None
    kind = type_node["kind"]
    if kind in LEFT_OUT_TYPES:
        raise ValueError(f"{where}: {kind} values are left out of this surface")
    if kind == "unknown":
        raise ValueError(f"{where}: an unknown-typed value is always null")
    if kind == "boolean":
        if not isinstance(value, bool):
            raise ValueError(f"{where}: boolean must be a JSON boolean")
        return value
    if kind == "int":
        if isinstance(value, bool) or not isinstance(value, int) or not -(2**31) <= value < 2**31:
            raise ValueError(f"{where}: int must be a 32-bit JSON integer")
        return value
    if kind == "long":
        if not isinstance(value, str) or not re.fullmatch(r"-?(0|[1-9][0-9]*)", value):
            raise ValueError(f"{where}: long must be a decimal string")
        number = int(value)
        if not -(2**63) <= number < 2**63:
            raise ValueError(f"{where}: long out of range")
        return number
    if kind in ("float", "double"):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{where}: {kind} must be a JSON number")
        return float(value)
    if kind == "decimal":
        scale = type_node["scale"]
        pattern = r"-?(0|[1-9][0-9]*)" + (rf"\.[0-9]{{{scale}}}" if scale else "")
        if not isinstance(value, str) or not re.fullmatch(pattern, value):
            raise ValueError(f"{where}: decimal must be a string with scale {scale}")
        return ("decimal", int(value.replace(".", "")), scale)
    if kind == "string":
        if not isinstance(value, str) or any(0xD800 <= ord(c) <= 0xDFFF for c in value):
            raise ValueError(f"{where}: string must hold Unicode scalar values")
        return value
    if kind == "date":
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ValueError(f"{where}: date must use YYYY-MM-DD")
        return date.fromisoformat(value)
    if kind == "time":
        match = TIME.fullmatch(value) if isinstance(value, str) else None
        if not match:
            raise ValueError(f"{where}: time must use HH:MM:SS[.fraction]")
        hours, minutes, seconds = int(match[1]), int(match[2]), int(match[3])
        return ("time", ((hours * 60 + minutes) * 60 + seconds) * 10**9 + int((match[4] or "").ljust(9, "0")))
    if kind in TIMESTAMP_TYPES:
        match = TIMESTAMP.fullmatch(value) if isinstance(value, str) else None
        if not match or bool(match[3]) != kind.startswith("timestamptz"):
            raise ValueError(f"{where}: timestamp zone must match type {kind}")
        if match[2] and len(match[2]) > (9 if kind.endswith("_ns") else 6):
            raise ValueError(f"{where}: timestamp exceeds {kind} precision")
        return ("timestamp", epoch_nanos(value))
    if kind == "uuid":
        if not isinstance(value, str) or str(uuid.UUID(value)) != value:
            raise ValueError(f"{where}: uuid must be canonical lowercase text")
        return value
    if kind in ("fixed", "binary"):
        if not isinstance(value, str) or not re.fullmatch(r"(?:[0-9A-F]{2})*", value):
            raise ValueError(f"{where}: {kind} must be uppercase hexadecimal bytes")
        data = bytes.fromhex(value)
        if kind == "fixed" and len(data) != type_node["length"]:
            raise ValueError(f"{where}: fixed[{type_node['length']}] needs {type_node['length']} bytes")
        return data
    if kind == "struct":
        if not isinstance(value, dict):
            raise ValueError(f"{where}: struct must be a JSON object keyed by field id")
        expected_keys = {str(f["id"]) for f in type_node["fields"]}
        if set(value) != expected_keys:
            raise ValueError(f"{where}: struct must carry exactly field ids {sorted(expected_keys)}")
        return {
            f["id"]: _decode(f["type"], value[str(f["id"])], f"{where}/{f['id']}")
            for f in type_node["fields"]
        }
    if kind == "list":
        if not isinstance(value, list):
            raise ValueError(f"{where}: list must be a JSON array")
        return [_decode(type_node["element"], v, f"{where}/{i}") for i, v in enumerate(value)]
    if kind == "map":
        if not isinstance(value, dict) or set(value) != {"keys", "values"} or len(value["keys"]) != len(value["values"]):
            raise ValueError(f"{where}: map must be {{\"keys\": [...], \"values\": [...]}} of equal length")
        keys = [_decode(type_node["key"], k, f"{where}/keys/{i}") for i, k in enumerate(value["keys"])]
        if None in keys:
            raise ValueError(f"{where}: map keys cannot be null")
        values = [_decode(type_node["value"], v, f"{where}/values/{i}") for i, v in enumerate(value["values"])]
        return MapValue(zip(keys, values))
    raise ValueError(f"{where}: unsupported type {kind}")


def _freeze(value):
    if isinstance(value, MapValue):
        return ("map", tuple(sorted(((_freeze(k), _freeze(v)) for k, v in value), key=repr)))
    if isinstance(value, dict):
        return ("struct", tuple(sorted((k, _freeze(v)) for k, v in value.items())))
    if isinstance(value, list):
        return ("list", tuple(_freeze(v) for v in value))
    if isinstance(value, float):
        return ("float", value)
    return value


def _mask(text):
    return "".join("n" if "0" <= c <= "9" else c if c in MASK_KEPT else "x" for c in text)


def _fixed_value(type_node):
    kind = type_node["kind"]
    if kind in ("unknown", "geometry", "geography"):
        raise Unsettled(f"spec does not settle mask-to-fixed-value for {kind}")
    if kind == "variant":
        raise ValueError("variant values are left out of this surface")
    return {
        "boolean": lambda: False,
        "int": lambda: 0,
        "long": lambda: 0,
        "float": lambda: 0.0,
        "double": lambda: 0.0,
        "decimal": lambda: ("decimal", 0, type_node.get("scale")),
        "string": lambda: "XXXXXXXX",
        "date": lambda: date(1970, 1, 1),
        "time": lambda: ("time", 0),
        "timestamp": lambda: ("timestamp", 0),
        "timestamptz": lambda: ("timestamp", 0),
        "timestamp_ns": lambda: ("timestamp", 0),
        "timestamptz_ns": lambda: ("timestamp", 0),
        "uuid": lambda: "00000000-0000-0000-0000-000000000000",
        "fixed": lambda: bytes(type_node.get("length", 0)),
        "binary": lambda: b"",
        "list": lambda: [],
        "map": lambda: MapValue(),
        "struct": lambda: {f["id"]: _fixed_value(f["type"]) for f in type_node.get("fields", [])},
    }[kind]()


def _applicable(action, type_node):
    kind = type_node["kind"]
    if action in STRING_ACTIONS:
        return kind == "string"
    if action in TRUNCATE_ACTIONS:
        return kind == "date" or kind in TIMESTAMP_TYPES
    if action == "sha-256-global":
        return kind in SHA_TYPES
    if action == "mask-to-fixed-value":
        return kind not in ("unknown", "geometry", "geography")
    return True


def _truncate(action, value):
    if isinstance(value, date):
        return date(value.year, 1 if action == "truncate-to-year" else value.month, 1)
    nanos = value[1]
    instant = EPOCH + timedelta(microseconds=nanos // 1000)
    start = datetime(instant.year, 1 if action == "truncate-to-year" else instant.month, 1, tzinfo=timezone.utc)
    delta = start - EPOCH
    return ("timestamp", (delta.days * 86400 + delta.seconds) * 10**9)


def _sha256_global(kind, value):
    if kind == "string":
        return hashlib.sha256(value.encode("utf-8")).hexdigest()
    if kind == "int":
        return int.from_bytes(hashlib.sha256(struct.pack("<i", value)).digest()[:4], "little", signed=True)
    if kind == "long":
        return int.from_bytes(hashlib.sha256(struct.pack("<q", value)).digest()[:8], "little", signed=True)
    return hashlib.sha256(value).digest()


def _apply_action(action, type_node, value):
    if action == "mask-to-fixed-value":
        return _fixed_value(type_node)
    if value is None:
        return None
    if action == "replace-with-null":
        return None
    if action == "mask-alphanum":
        return _mask(value)
    if action == "show-first-4":
        return value if len(value) <= 4 else value[:4] + _mask(value[4:])
    if action == "show-last-4":
        return value if len(value) <= 4 else _mask(value[:-4]) + value[-4:]
    if action in TRUNCATE_ACTIONS:
        return _truncate(action, value)
    if action == "sha-256-global":
        return _sha256_global(type_node["kind"], value)
    raise ValueError(f"no rule for action {action}")


def _apply_at(value, type_node, target, ancestors, action, target_type):
    """Apply an action to every value of field `target` inside a decoded value."""
    if value is None:
        if action == "mask-to-fixed-value":
            raise Unsettled("spec does not settle mask-to-fixed-value under a null parent")
        return None
    kind = type_node["kind"]
    if kind == "struct":
        result = dict(value)
        for field in type_node["fields"]:
            if field["id"] == target:
                result[target] = _apply_action(action, target_type, value[target])
            elif field["id"] in ancestors:
                result[field["id"]] = _apply_at(value[field["id"]], field["type"], target, ancestors, action, target_type)
        return result
    if kind == "list":
        if type_node["element_id"] == target:
            return [_apply_action(action, target_type, v) for v in value]
        return [_apply_at(v, type_node["element"], target, ancestors, action, target_type) for v in value]
    if kind == "map":
        if type_node["value_id"] == target:
            return MapValue((k, _apply_action(action, target_type, v)) for k, v in value)
        return MapValue((k, _apply_at(v, type_node["value"], target, ancestors, action, target_type)) for k, v in value)
    raise ValueError(f"field {target} is not inside a nested type")


def _check_projections(projections, fields, read_ids):
    """Raise RestrictionFailure where the spec requires the reader to fail."""
    seen = set()
    for projection in projections:
        field_id = projection["field-id"]
        if field_id in seen:
            raise RestrictionFailure(f"duplicate projection for field id {field_id}")
        seen.add(field_id)
    for projection in projections:
        field_id = projection["field-id"]
        info = fields.get(field_id)
        if info is None:
            continue
        if info["role"] == "key":
            raise RestrictionFailure(f"projection targets map key field id {field_id}")
        if any(other in seen for other in info["ancestors"]):
            raise RestrictionFailure(f"projections on field id {field_id} and a field that contains it")
        if projection["action"] == "replace-with-null" and info["required"]:
            raise RestrictionFailure(f"replace-with-null on required field id {field_id}")
    for projection in projections:
        field_id, action = projection["field-id"], projection["action"]
        info = fields.get(field_id)
        is_read = info is not None and info["top"] in read_ids
        if action not in KNOWN_ACTIONS and is_read:
            raise RestrictionFailure(f"unrecognized action {json.dumps(action)}")
    for projection in projections:
        field_id, action = projection["field-id"], projection["action"]
        info = fields.get(field_id)
        if info is None:
            raise Unsettled(f"spec does not settle a projection on field id {field_id}, which the schema lacks")
        if action not in KNOWN_ACTIONS:
            raise Unsettled(f"spec does not settle an unrecognized action on unread field id {field_id}")
        if action == "sha-256-query-local":
            raise ValueError("sha-256-query-local is left out of this surface: its output is not fixed")
        if any(fields[a]["role"] == "key" for a in info["ancestors"]):
            raise Unsettled(f"spec does not settle a projection on field id {field_id} inside a map key")
        if not _applicable(action, info["type"]):
            raise Unsettled(
                f"spec does not settle whether a reader fails on {action} for "
                f"{info['type']['kind']}"
            )


def restrict(schema, rows, read_restrictions, projected_field_ids):
    """Apply ReadRestrictions to decoded rows, or raise RestrictionFailure."""
    struct_type = _parse_type(schema, "schema")
    fields = _index_fields(struct_type)
    top_ids = [f["id"] for f in struct_type["fields"]]
    read_ids = top_ids if projected_field_ids is None else projected_field_ids
    if any(field_id not in top_ids for field_id in read_ids):
        raise ValueError("projected_field_ids must name top-level fields")
    projections = (read_restrictions or {}).get("required-column-projections") or []
    _check_projections(projections, fields, read_ids)

    output = []
    for row in rows:
        result = dict(row)
        for projection in projections:
            field_id, action = projection["field-id"], projection["action"]
            info = fields[field_id]
            if info["top"] not in read_ids:
                continue
            if info["top"] == field_id:
                result[field_id] = _apply_action(action, info["type"], result[field_id])
            else:
                top = info["top"]
                top_type = next(f["type"] for f in struct_type["fields"] if f["id"] == top)
                result[top] = _apply_at(result[top], top_type, field_id, set(info["ancestors"]), action, info["type"])
        output.append({field_id: result[field_id] for field_id in read_ids})
    return output


def _read_restrictions_errors(path, doc):
    errors = []
    for index, case in enumerate(doc.get("cases", [])):
        label = f"{path}: cases/{index} ({case.get('id')})"
        source = case["input"]
        try:
            struct_type = _parse_type(source["schema"], "schema")
            rows = [_decode(struct_type, row, f"input/rows/{i}") for i, row in enumerate(source["rows"])]
            output = restrict(source["schema"], rows, source["read_restrictions"], source.get("projected_field_ids"))
        except RestrictionFailure as failure:
            if case["valid"]:
                errors.append(f"{label}: the reader must fail ({failure}), but the case is valid")
            continue
        except (ValueError, KeyError, TypeError) as exc:
            errors.append(f"{label}: {exc}")
            continue
        if not case["valid"]:
            errors.append(f"{label}: the case is invalid, but the restrictions apply without failing")
            continue
        read_ids = source.get("projected_field_ids") or [f["id"] for f in struct_type["fields"]]
        projected_type = {"kind": "struct", "fields": [f for f in struct_type["fields"] if f["id"] in read_ids]}
        try:
            expected = [_decode(projected_type, row, f"decoded/rows/{i}") for i, row in enumerate(case["decoded"]["rows"])]
        except ValueError as exc:
            errors.append(f"{label}: {exc}")
            continue
        actual_rows = Counter(_freeze(row) for row in output)
        expected_rows = Counter(_freeze(row) for row in expected)
        if actual_rows != expected_rows:
            errors.append(
                f"{label}: expected rows differ: missing {sorted(map(repr, (actual_rows - expected_rows).elements()))}, "
                f"unexpected {sorted(map(repr, (expected_rows - actual_rows).elements()))}"
            )
    return errors


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "."
    base_validator = jsonschema.Draft202012Validator(_load_schema("cases.base.schema.json"))
    types_validator = jsonschema.Draft202012Validator(_load_schema("cases.types.schema.json"))
    partition_transforms_validator = jsonschema.Draft202012Validator(
        _load_schema("cases.partition-transforms.schema.json")
    )
    read_restrictions_validator = jsonschema.Draft202012Validator(
        _load_schema("cases.read-restrictions.schema.json")
    )

    files = sorted(
        path
        for spec_root in SPEC_ROOTS
        for path in glob.glob(f"{root}/{spec_root}/**/cases.json", recursive=True)
    )
    if not files:
        print("no cases.json files found", file=sys.stderr)
        return 1

    errors = []
    seen_ids = {}
    total = 0
    for path in files:
        try:
            with open(path, encoding="utf-8") as fh:
                doc = json.load(fh)
        except json.JSONDecodeError as e:
            errors.append(f"{path}: invalid JSON: {e}")
            continue

        file_error_count = len(errors)
        validators = [base_validator]
        if _is_types_surface(path):
            validators.append(types_validator)
        if _is_partition_transforms_surface(path):
            validators.append(partition_transforms_validator)
        if _is_read_restrictions_surface(path):
            validators.append(read_restrictions_validator)
        for validator in validators:
            for err in sorted(validator.iter_errors(doc), key=str):
                where = "/".join(str(p) for p in err.absolute_path) or "(root)"
                errors.append(f"{path}: {where}: {err.message}")

        if _is_partition_transforms_surface(path):
            errors.extend(
                _partition_transform_errors(
                    path, doc, check_values=len(errors) == file_error_count
                )
            )

        if _is_read_restrictions_surface(path) and len(errors) == file_error_count:
            errors.extend(_read_restrictions_errors(path, doc))

        cases = doc.get("cases") if isinstance(doc, dict) else None
        if isinstance(cases, list):
            # ids are unique per surface (the top-level dir under a spec root), so
            # another surface may reuse names like int/string/timestamp.
            surface = _surface_key(os.path.relpath(path, root))
            for i, case in enumerate(cases):
                if isinstance(case, dict) and isinstance(case.get("id"), str) and case["id"]:
                    cid = case["id"]
                    key = (surface, cid)
                    if key in seen_ids:
                        errors.append(f"{path}[{i}]: duplicate id '{cid}' in surface '{surface}' (first seen at {seen_ids[key]})")
                    else:
                        seen_ids[key] = f"{path}[{i}]"
            total += len(cases)
            print(f"  {path}: {len(cases)} cases")

    if errors:
        print(f"\nFAILED: {len(errors)} problem(s) in {len(files)} file(s):", file=sys.stderr)
        for e in errors:
            print(f"  {e}", file=sys.stderr)
        return 1

    print(f"\nOK: {total} cases across {len(files)} file(s), {len(seen_ids)} unique ids.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
