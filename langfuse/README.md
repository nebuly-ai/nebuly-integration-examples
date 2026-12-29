# Langfuse → Nebuly Sync

Incremental export that pulls traces and observations from the [Langfuse](https://langfuse.com/) v3 public API, converts them to Nebuly interactions, and POSTs each one to the [ingestion endpoint](https://docs.nebuly.com/tracking/api-reference/events/post-events-interaction-with-trace-v2) (v3).

```
Langfuse public API (traces + observations) → pair conversion → Nebuly ingestion
```

## Prerequisites

- Python ≥ 3.12
- [Poetry](https://python-poetry.org/docs/#installing-with-the-official-installer)
- Langfuse project API keys (public + secret) with access to the public API

## Setup

```bash
git clone https://github.com/nebuly-ai/nebuly-integration-examples.git
cd nebuly-integration-examples/langfuse
poetry install
cp .env.example .env
# Edit .env with your keys
```

## Configuration

### Environment variables

| Variable                    | Required | Default                                                                      | Description                                              |
| --------------------------- | -------- | ---------------------------------------------------------------------------- | -------------------------------------------------------- |
| `LANGFUSE_PUBLIC_KEY`       | yes      | —                                                                            | Langfuse public key                                      |
| `LANGFUSE_SECRET_KEY`       | yes      | —                                                                            | Langfuse secret key                                      |
| `NEBULY_API_KEY`            | yes      | —                                                                            | Nebuly secret key, from Settings → Projects → Secret keys |
| `LANGFUSE_BASE_URL`           | no       | `https://cloud.langfuse.com`                                                 | Langfuse origin (cloud or self-hosted)                   |
| `LANGFUSE_SETTLE_LAG_SECONDS` | no       | `900`                                                                        | Do not sync traces newer than `now - lag`                |
| `NEBULY_ENDPOINT`             | no       | `https://backend.nebuly.com/event-ingestion/api/v3/events/trace_interaction` | Nebuly ingestion endpoint                                |
| `ANONYMIZE`                   | no       | `false`                                                                      | Set to `true` to anonymize content in the Nebuly payload |
| `MAX_CONCURRENCY`             | no       | `5`                                                                          | Max in-flight requests per service (Langfuse and Nebuly) |

For self-hosted Langfuse, set `LANGFUSE_BASE_URL` to your instance origin (e.g. `https://langfuse.mycompany.com`) with no `/api/public` suffix.

### CLI flags

| Flag          | Description                                           |
| ------------- | ----------------------------------------------------- |
| `--from-date` | ISO start (required on first run)                     |
| `--to-date`   | ISO end (default: now − settle lag)                   |
| `--cache-dir` | Coverage directory (default: `./.cache`)              |
| `--dry-run`   | No POSTs or cache writes                              |
| `--verbose`   | Debug logging                                         |
| `--yes`       | Confirm gap-creating runs without prompting           |
| `--concurrency` | Max in-flight requests per service (overrides `MAX_CONCURRENCY`, default 5) |

**Migration:** replace `START_DATE` / `END_DATE` and `langfuse_to_nebuly.py` with `python -m langfuse_sync --from-date …`.

## Caching & resumable sync

Coverage is stored in `.cache/coverage.json` (`coverage_from`, `coverage_until`, `coverage_until_ids`).

- First run without cache **requires** `--from-date`.
- **Tail / new data:** after each POST (including 413 skips and empty traces), `coverage_until` moves forward and `coverage.json` is rewritten — resume with `poetry run python -m langfuse_sync`.
- **Backfill** (dates before the existing watermark): sends proceed, but `coverage_until` is not moved backward; `coverage_from` updates when that interval finishes.
- `--dry-run` does not persist cache or POST.
- Reset with `rm -rf .cache`.

## Concurrency & retries

Within each day chunk, Langfuse pages and Nebuly POSTs run concurrently, with at most `MAX_CONCURRENCY` requests in flight per service. Day chunks themselves are processed one after another.

- **Retries:** transport errors, HTTP 429 and 5xx are retried up to 10 times with full-jitter exponential backoff (capped at 60s).
- **Rate limits:** a `Retry-After` header (seconds or HTTP-date) is honored. On a 429 it also pauses every worker for that service, so the other workers do not keep hitting the limit.
- **Ordered watermark:** `coverage_until` only advances through the contiguous prefix of traces that were already sent. If a send fails after all retries, the run stops and the traces that were in flight at that moment (at most `MAX_CONCURRENCY - 1`) may be sent again on the next run.
- If Langfuse Cloud rate limits you, lower the value with `--concurrency`.

## Running

```bash
poetry run python -m langfuse_sync --from-date 2026-01-01
poetry run python -m langfuse_sync --from-date 2026-06-01 --to-date 2026-06-23 --dry-run --verbose
poetry run python -m langfuse_sync
```

## Cache token counts

Normalize each generation before grouping. OpenAI priority and flex calls report every token not read from cache in `input_priority` or `input_flex`, cache writes included. For them, subtract the known writes from that count and ignore `usageDetails.input` and `usage.input`.

For other calls, when reads and writes are both known, add the other uncached buckets, such as `input_audio_tokens`, to `usageDetails.input`, including zero. If `usageDetails.input` is absent, subtract the verified reads and writes once from `usage.input`. Without a cache breakdown, use the full `usage.input` when it covers `usageDetails.input`. For example, 100 text tokens and 50 audio tokens give 150 input tokens. If the aggregate is missing, invalid or smaller than the reported input, keep `usageDetails.input`.

For a partial breakdown, subtract only verified counts from a reliable `usage.input`. A prompt of 10,000 with 8,500 reads and unknown writes gives `input_tokens=1500`, even when only 1,000 are confirmed ordinary. If the prompt size is missing or less than the known components, keep only reliable counts. Leave unknown cache counts null. The connector sends no separate input total. Embedding and retrieval traces omit both cache fields.

| Nebuly field | Accepted Langfuse keys |
| --- | --- |
| `cache_read_input_tokens` | `input_cached_tokens`, `input_cache_read`, `input_priority_cache_read`, `input_flex_cache_read`, `cache_read_input_tokens`, `cached_content_token_count` |
| `cache_write_input_tokens` | `input_cache_write_tokens`, `input_cache_creation`, `input_priority_cache_creation`, `input_flex_cache_creation`, `cache_creation_input_tokens`, `cache_write_tokens`, `input_cache_write`, `cache_write_input_tokens` |

Each count accepts non-negative integers, including zero. Matching aliases count once. If valid aliases disagree, the sync logs a warning and sends `null` for that count. Missing or invalid counts also yield `null`. The sync preserves the generation’s output and supplied cost, including zero.

If `usageDetails` is missing or malformed, the sync sends both cache counts as `null`. It still reads ordinary input and output totals from `usage` and keeps the supplied cost.

Langfuse can subtract writes with a specific lifetime from the generic write count, leaving zero or a partial count. The sync sends `cache_write_input_tokens: null` when any of `input_cache_creation_5m`, `input_cache_creation_1h`, `input_ephemeral_5m_input_tokens`, `input_ephemeral_1h_input_tokens`, `input_cache_write_30m_tokens` or `input_cache_write_12h_tokens` contains a positive integer. It never sums or forwards these lifetime counts. Zero and invalid lifetime values leave a valid write count unchanged.

## Known limitations

- **Trace updates after settle lag:** Langfuse v3 has no trace `updatedAt`; late changes are not re-sent. Increase `LANGFUSE_SETTLE_LAG_SECONDS` for long runs.
- **Langfuse Cloud legacy API sunset (Nov 16, 2026):** This integration targets self-hosted v3 page APIs; v4 is out of scope.
- **Skipped empty traces:** Empty input and output are not POSTed; watermark still advances.
- **HTTP 413:** Skipped with a warning; watermark advances.
- **Tags & metadata:** Langfuse trace tags map to Nebuly tags (`team:Engineering` → key `team`). Trace `metadata` is flattened into dot-separated keys; list values of scalars join with `, `; Langfuse tags win on name collisions. Observation metadata is not sent.

## Layout

- `langfuse_sync/` — config, coverage, sync, converter, clients
- `python -m langfuse_sync` — entry point

## References

- [Langfuse public API](https://langfuse.com/docs/api-and-data-platform/features/public-api)
- [Nebuly ingestion API reference](https://docs.nebuly.com/tracking/api-reference/events/post-events-interaction-with-trace-v2)
