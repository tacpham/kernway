# kernway-ui conformance vectors

Every `*.json` here is a list of groups: `{ description, schema, tests: [{ description, data, errors }] }`.
A validator is kernway-ui compatible when, for **every** test, `validate(schema, data)` returns exactly
`errors`, compared as a set (order is free). Each error is `{ path, code, params? }`: `path` is a JSON
Pointer into the data, `code` the keyword (`required`, `minimum`…) or `x-ui-*`, `params` the keyword's
value under its own name (`{ "minimum": 1 }`). This is the error format of backend-contract.md section 3.

The JS validator (`src/schema/validate.ts`) runs them with `node --test test/schema/`; a server in another
language must pass the same files (backend-contract.md section 4).

## Rules that differ from plain JSON Schema
- `required` (and `x-ui-requiredWhen`) fails for a missing key, `null` and `""`. `0`, `false`, `" "` are values.
- A field whose `x-ui-visibleWhen` is false is not required, not validated, and not an extra key.
- A value of the wrong `type` reports only `type`; nothing else is checked on it.
- `minLength` / `maxLength` count Unicode code points (one emoji is one character).
- `pattern` is an ECMAScript regular expression with the `u` flag, unanchored unless it says `^…$`.
- `format`: `email`, `date` (`YYYY-MM-DD`, a real calendar day), `time` (`HH:MM` or `HH:MM:SS`),
  `date-time` (UTC with `Z`, optional fraction), `uri` (has a scheme), `uuid`. Only strings are checked.
- `multipleOf` allows the rounding of binary fractions (`0.3` is a multiple of `0.1`).
- `uniqueItems` reports each repeat at its own index; `1` and `1.0` are equal, objects compare by content.
- Only local `$ref` (`#/$defs/…`); siblings of `$ref` apply too.

## Conditions (`x-ui-visibleWhen`, `x-ui-requiredWhen`, `x-ui-readonlyWhen`)
`{ "$field": "/abs/pointer", "<op>": value }` with exactly one op, or `{ "fn": "name" }`.
- `eq` / `ne`: deep JSON equality (`ne` is true for a missing value).
- `in` / `notIn`: membership in an array (`notIn` is true for a missing value).
- `empty` / `notEmpty`: empty is missing, `null`, `""`, `[]` or `{}`.
- `gt` `gte` `lt` `lte`: numbers with numbers, strings with strings (ISO dates compare as text); any
  other pair, or a missing value, is false.

## `x-ui-range` (a `{ from, to }` value)
- Both ends `required` unless `openEnded`. Ends are dates or UTC date-times; anything else is
  `format` (`date-time`) on that end. A non-object value is `type` (`object`).
- `from > to` → `x-ui-range` `{ rule: "order" }` on the range; else `to − from` over `maxSpanDays` days
  (half-open: `2026-01-01` to `2026-02-01` is 31 days) → `{ rule: "maxSpanDays", maxSpanDays }`.
- `min` / `max` (a date or `{ "$field": … }`; no bound when the field is empty): `from < min` →
  `{ rule: "min", min }` on `/from`; `to > max` → `{ rule: "max", max }` on `/to`.
- With `"format": "time"` on the range the ends are times of one day (`HH:MM`, `HH:MM:SS`); anything
  else is `format` (`time`) on that end. `from > to` is `order`, unless `overnight` (the range runs past
  midnight: `22:00` to `06:00`). `min` / `max` are times, checked as above; `maxSpanDays` does not apply.

## Named functions (`registry.ts`)
A rule returns nothing (valid) or an error / list of errors; `path` defaults to the rule's place (or the
first of `fields`), `code` to `x-ui-validate`, and `params` always gets `rule: <name>`. Rules run only on
present values of the right type. The vectors use:

| Name | Kind | Behaviour |
|---|---|---|
| `even` | rule | fails for a number that is not even |
| `dateOrder` | rule | fails when `/from` and `/to` are both strings and `/from > /to` |
| `vnPhone` | rule | fails for a string that is not `0` + 9 digits, with code `phone`, params `{ digits: 10 }` |
| `isCompany` | predicate | `/type` equals `"company"` |
| `closedDays` | dates | true for Saturdays, Sundays (UTC weekday of the day) and `2026-12-25` |

`x-ui-disabledDates` names a dates function: a string `YYYY-MM-DD` value it blocks is
`x-ui-disabledDates` with params `{ date }`. On a date range (`x-ui-range`, not `"format": "time"`) the
ends are checked: `from` (error on `/from`) and the last day, the day before `to` (error on `/to`, params
`{ date: <last day> }`). Other values are not checked.

An unregistered name is an error of the schema, never skipped.
