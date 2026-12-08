<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
  -->

# Read restrictions

A reader that supports read restrictions returns the same rows, or fails the
same queries, in every implementation when it applies the `ReadRestrictions`
object a REST catalog returns in `LoadTableResult`. The
[Iceberg REST Catalog Spec](https://github.com/apache/iceberg/blob/ce1ce419f90354a86ea7a8d7552f8418e4da7a1a/open-api/rest-catalog-open-api.yaml#L3917-L4227)
is the source of truth for this surface.

## Assertion

```
restrict(schema, rows, read_restrictions, projected_field_ids) == expected_rows   # valid: true
restrict(schema, rows, read_restrictions, projected_field_ids) fails              # valid: false
```

`restrict` applies `required-column-projections` to each row and returns the
columns in `projected_field_ids`. The returned rows and the expected rows are
compared as multisets, because the specification fixes no row order.

## Scope

This surface covers the `ReadRestrictions` object: each action in
`required-column-projections`, the rules that field states, and the rules that
govern the object as a whole.
The shape of the payload (required keys, value types, the action discriminator)
is fixed by the schemas in the
[Iceberg REST Catalog Spec](https://github.com/apache/iceberg/blob/ce1ce419f90354a86ea7a8d7552f8418e4da7a1a/open-api/rest-catalog-open-api.yaml#L3917-L4227)
and is not repeated here. A `valid: false` case covers a rule those schemas
cannot express, where the spec requires the reader to fail the query.

Consumers subscribe by subdirectory:

- `read-restrictions/` - the object as a whole: an empty object imposes nothing;
  an action the reader cannot apply fails the query.
- `required-column-projections/` - one subdirectory per action, plus `rules/`
  for the field's numbered rules. Subscribing to this directory subscribes to
  every action; an implementation that supports only some actions subscribes to
  their subdirectories.
  - `mask-alphanum/`, `show-first-4/`, `show-last-4/` - redaction by Unicode code
    point, with `0`-`9` as the only digits.
  - `mask-to-fixed-value/` - the listed fixed value for every primitive type,
    `list`, `map`, and `struct`; null input is replaced too.
  - `replace-with-null/` - optional values become null; a required field fails.
  - `truncate-to-year/`, `truncate-to-month/` - `date` and every timestamp type;
    `timestamptz` and `timestamptz_ns` truncate in UTC.
  - `sha-256-global/` - `string`, `int`, `long`, and `binary` input encodings and
    output encodings.
  - `rules/` - columns not listed are unchanged; a duplicate field id, a map key
    target, or projections on both a nested field and a field within it fail; a
    projection on a column that is not read does not apply; projections on a
    struct field, list element, or map value apply to every such value.

## Case format

Each `cases.json` holds a `cases` array. A case has this shape:

```json
{
  "id": "show-last-4-spec-example",
  "valid": true,
  "input": {
    "schema": {
      "type": "struct",
      "schema-id": 0,
      "fields": [{ "id": 1, "name": "c", "required": false, "type": "string" }]
    },
    "rows": [{ "1": "4111-1111-1111-4444" }, { "1": null }],
    "read_restrictions": { "required-column-projections": [{ "field-id": 1, "action": "show-last-4" }] }
  },
  "decoded": { "rows": [{ "1": "nnnn-nnnn-nnnn-4444" }, { "1": null }] },
  "clause": "ShowLast4: the spec's example",
  "spec_ref": "open-api/rest-catalog-open-api.yaml#/components/schemas/ShowLast4"
}
```

| field | meaning |
| --- | --- |
| `id` | case id, unique within this surface |
| `valid` | `true` when the reader returns `decoded.rows`; `false` when it must fail the query |
| `input.schema` | the table schema, as Iceberg schema JSON |
| `input.rows` | the table's rows, keyed by field id |
| `input.read_restrictions` | the `ReadRestrictions` payload, verbatim |
| `input.projected_field_ids` | the top-level field ids the query reads, in order; absent means every top-level field |
| `decoded.rows` | the rows the query returns, keyed by field id, holding only the projected fields |
| `clause` | the specification rule or example the case pins |
| `spec_ref` | a JSON pointer into `open-api/rest-catalog-open-api.yaml` |

A `valid: false` case carries no `decoded` and holds at least one non-null value
in the column it restricts, so a reader that checks restrictions only while
reading values still fails it.

## Values

Rows use the specification's
[JSON single-value serialization](https://github.com/apache/iceberg/blob/main/format/spec.md#json-single-value-serialization):
a struct is an object keyed by field id, a list is an array, and a map is an
object with `keys` and `values` arrays. Every null is written explicitly.
Primitive values follow the
[language-neutral values](../../table-spec/partition-transforms/README.md#language-neutral-values)
of the partition transforms surface: `long` values are decimal strings, decimals
keep their scale, binary and fixed values are uppercase hexadecimal, and dates,
times, and timestamps use ISO forms. Offset-equivalent `timestamptz` strings
name the same instant.

## Procedure and comparison

For each case in a subscribed directory:

1. Create a table with `input.schema` holding `input.rows`.
2. Apply `input.read_restrictions` to a scan of that table that reads
   `input.projected_field_ids`, through the implementation's read-restriction
   support.
3. For a `valid: true` case, decode each returned value as the type the schema
   gives its field id, and compare the returned rows with `decoded.rows` as a
   multiset. List elements keep their order; map entries compare as a set of
   key and value pairs.
4. For a `valid: false` case, the query must fail rather than return rows.

Report every difference. A failure is labeled `<subdirectory>/<case-id>`. A
runner reports `pass`, `fail`, or `skip`; `skip` means the subdirectory or an
action in it is unsupported and was not run.

## Provenance

Expected values come from the action definitions and the rules in the Iceberg
REST Catalog Spec at commit
[`ce1ce41`](https://github.com/apache/iceberg/blob/ce1ce419f90354a86ea7a8d7552f8418e4da7a1a/open-api/rest-catalog-open-api.yaml#L3917-L4227),
whose `ReadRestrictions` text matches the commit
[apache/iceberg-verification#8](https://github.com/apache/iceberg-verification/issues/8)
cites. The `sha-256-global` digests were computed with `shasum -a 256` over the
input bytes the specification defines.

Run `make validate` to recompute every case from its input. The validator in
`dev/validate-fixtures.py` applies each action and each rule using
only Python's standard library, and fails a case whose expected rows differ, a
`valid: false` case that applies without failing, and any case whose outcome the
specification does not settle.

## Questions this surface is waiting on

These cases are left out until the specification settles them:

- Whether a reader must fail when an action targets a type outside the action's
  "Applicable to" set. The specification says only that a server must not send
  one.
- Whether a reader must fail when a projection references a field id the
  schema lacks.
- Whether an unrecognized action on a column the query does not read fails the
  query, or does not apply because the column is not read.

## Left out on purpose

- `sha-256-query-local`, whose output depends on a random per-query salt the
  reader does not expose.
- Values of `variant`, `geometry`, and `geography`, for which this repository has
  no language-neutral value encoding yet, and `mask-to-fixed-value` for those
  types.
- Caching, authentication scope, and later `planTableScan` and `fetchScanTasks`
  calls, which are protocol behavior.
