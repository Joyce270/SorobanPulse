# Soroban Event Topic Decoding Conventions

This document specifies how SorobanPulse decodes, normalizes, and filters Soroban contract event topics across the indexer, contract spec layer (`src/contract_specs.rs`), and explorer API (`src/handlers/contracts.rs`).

## Topic Model

Soroban contract events carry between `0` and `4` positional topic segments (`topic[0]` through `topic[3]`). Any event payload declaring more than `4` topic segments is rejected with `400 Bad Request`.

Conventionally:
- **`topic[0]`**: Event name symbol (for example `Symbol("transfer")`, `Symbol("mint")`, `Symbol("burn")`, `Symbol("approve")`).
- **`topic[1..3]`**: Indexed event arguments (for example `Address(from)`, `Address(to)`, asset identifiers, or numeric keys).

## Supported Input Encodings

`decode_event_topic(position, raw)` treats every RPC and on-chain input as untrusted and evaluates encodings in strict precedence order:

| Precedence | Input Shape | `encoding` | Bounds & Validation |
|------------|-------------|------------|---------------------|
| 1 | Base64-encoded XDR `ScVal` string | `"xdr_base64"` | String length `<= 4096`, XDR decode limit `2048` bytes |
| 2 | `stellar-xdr` serde JSON `ScVal` object | `"scval_json"` | JSON nesting depth `<= MAX_SCVAL_JSON_DEPTH` (64) |
| 3 | Plain UTF-8 string | `"plain_string"` | Length `<= 256`, no control characters |
| 4 | Anything else (malformed, unknown tag, oversized, too deep, `null`) | `"unknown"` | Deterministic fallback (`decoded = false`) |

## Canonical `ScVal` Display Conventions

| `ScVal` Variant | `scval_type` | `value` (JSON) | `display` (String) |
|-----------------|--------------|----------------|--------------------|
| `Symbol(s)` | `"symbol"` | `"transfer"` | `"transfer"` |
| `String(s)` | `"string"` | `"hello"` | `"hello"` |
| `Address(a)` | `"address"` | `"G..."` or `"C..."` | Stellar strkey |
| `Bool(b)` | `"bool"` | `true` / `false` | `"true"` / `"false"` |
| `Void` | `"void"` | `null` | `"void"` |
| `U32(n)` / `I32(n)` | `"u32"` / `"i32"` | JSON number | Decimal string |
| `U64(n)` / `I64(n)` | `"u64"` / `"i64"` | Decimal string | Decimal string |
| `U128(n)` / `I128(n)` | `"u128"` / `"i128"` | Decimal string | Decimal string |
| `Timepoint(t)` / `Duration(d)` | `"timepoint"` / `"duration"` | Decimal string | Decimal string |
| `Bytes(b)` | `"bytes"` | Standard base64 string | Standard base64 string |
| `Vec(items)` | `"vec"` | JSON array of native values | Compact JSON string |
| Unknown / malformed | `"unknown"` | `null` | `"<unknown>"` |

64-bit and 128-bit integers are always serialized as decimal strings to avoid precision loss in JavaScript/JSON consumers.

## Unknown & Untrusted Data Behavior

- Malformed base64, truncated XDR, unrecognized JSON tags, control characters, and deeply nested payloads never panic or drop the surrounding event.
- Each failing topic segment resolves to:
  ```json
  {
    "position": 1,
    "scval_type": "unknown",
    "value": null,
    "display": "<unknown>",
    "encoding": "unknown",
    "decoded": false
  }
  ```
- Unknown segments never satisfy a non-wildcard topic filter (`decoded == true` is required for matching).

## Network & Spec-Version Boundaries

- Contract spec cache keys are scoped by chain identity (`STELLAR_NETWORK` or RPC URL) + WASM hash so distinct networks never share decoded spec state.
- Declared `schema_version` query parameters are validated strictly (`v<positive-integer>`) before lookup and never echo raw untrusted input on error.
- Stellar Asset Contracts (SACs) have no WASM `contractspecv0` section and resolve predictably to `"no_wasm_spec"`.

## Topic-Based Contract Event Explorer API

Query events for a contract with positional topic filters:

```http
GET /v1/contracts/{contract_id}/events?topic_0=transfer&topic_1=GA5Z...&topic_2=*&limit=20
```

Or using comma-separated positional syntax (up to 4 segments, `*` for wildcard):

```http
GET /v1/contracts/{contract_id}/events?topics=transfer,*,CA7Q...
```

Supported query parameters:
- `topic_0`, `topic_1`, `topic_2`, `topic_3`: Exact match on topic slot `0..3` (`*` acts as a wildcard).
- `topic_sym`: Backward-compatible alias for `topic_0`.
- `topics`: Comma-separated positional pattern (`max 4 segments`). Explicit `topic_0..topic_3` parameters take precedence over `topics`.
- `event_type`: Optional `contract`, `diagnostic`, or `system`.
- `from_ledger`, `to_ledger`: Optional inclusive ledger bounds.
- `schema_version`: Optional validated schema version (`v1`, `v2`, ...).
- `page`, `limit` (`1..=100`), `sort` (`asc` | `desc`).

Each returned event includes a `decoded_topics` array following the schema above.
