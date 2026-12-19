# RFC 9457 Problem Details

HTTP errors should use `application/problem+json` with:

- `type`
- `title`
- `status`
- `detail`
- `instance`
- `trace_id`

## Stable Error Codes and Retry Guidance (Issue #1764)

Every `application/problem+json` failure response also includes:

- `code`: stable, machine-readable error code (e.g. `VALIDATION_ERROR`, `DATABASE_TIMEOUT`, `UPSTREAM_RATE_LIMITED`). Also emitted in the `X-Error-Code` HTTP response header.
- `retryable`: boolean indicating whether retrying the request is safe and recommended.
- `retry_after_seconds`: optional suggested wait duration before the next attempt (also emitted as the standard `Retry-After` HTTP header for retryable failures).
- `retry_guidance`: structured object with `{ retryable, retry_after_seconds, strategy, guidance }` where `strategy` is one of `"none"`, `"fixed"`, or `"exponential_jitter"`.
