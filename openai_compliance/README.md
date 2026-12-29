# OpenAI ChatGPT Compliance → Nebuly Sync

Sync tool that polls the OpenAI **ChatGPT Compliance Logs Platform**, assembles ChatGPT conversations from `CONVERSATION_MESSAGE` plus `APP_LOG` retrieval traces, assembles Codex turns from `CODEX_LOG` (with optional cost from `CODEX_TURN`), and POSTs each interaction to Nebuly's [trace interaction endpoint](https://docs.nebuly.com/tracking/api-reference/events/post-events-interaction-with-trace-v2).

```
Compliance Logs (JSONL files per event type) → SQLite assembly → Nebuly ingestion
```

**Codex interactions typically reach Nebuly 2–3 hours after they happen**, by design. The sync waits for OpenAI's per-turn `CODEX_TURN` analytics records before emitting Codex interactions with cost. This integration is meant for **analytics and compliance**, not realtime monitoring. Set `CODEX_COST_WAIT_HOURS=0` to send Codex sooner without cost (tokens and classification tags from `CODEX_TURN` are omitted when you skip the wait).

## Prerequisites

- Python ≥ 3.12
- [Poetry](https://python-poetry.org/docs/#installing-with-the-official-installer)
- ChatGPT **Enterprise** or **Edu** workspace with Compliance Logs enabled

## API access

All list/download calls use:

`GET https://api.chatgpt.com/v1/compliance/workspaces/{workspace_id}/logs`

`COMPLIANCE_WORKSPACE_ID` must be the workspace **UUID** from the admin console (not an `org-*` id). Organization-scoped routes only cover a subset of event types; this integration always uses the workspace path.

Recommended fine-grained scopes (or use the broad `chatgpt.enterprise.compliance_logs_platform.read`):

| Scope | Used for |
| ----- | -------- |
| `conversation_message.read` | Chat messages |
| `app_log.read` | Retrieval traces |
| `codex_log.read` | Codex event stream |
| `workspace_analytics.read` | `CODEX_TURN` cost and classification (optional if `CODEX_COST_WAIT_HOURS=0`) |

## Setup

```bash
git clone https://github.com/nebuly-ai/nebuly-integration-examples.git
cd nebuly-integration-examples/openai_compliance
poetry install
# For ENTRA_FETCH=true: poetry install --with entra
cp .env.example .env
# Edit .env with your keys
```

## Configuration

### Environment variables

| Variable | Required | Default | Description |
| -------- | -------- | ------- | ----------- |
| `NEBULY_API_KEY` | yes* | none | Nebuly secret key (*not required when `CSV_EXPORT=true`) |
| `COMPLIANCE_API_KEY` | yes | none | Compliance API bearer token |
| `COMPLIANCE_WORKSPACE_ID` | yes | none | Workspace UUID for `/workspaces/{id}/logs` |
| `COMPLIANCE_BASE_URL` | no | `https://api.chatgpt.com/v1/compliance` | Compliance API base URL |
| `NEBULY_ENDPOINT` | no | Nebuly production ingestion URL | Nebuly ingestion endpoint |
| `COMPLIANCE_MAX_REQUESTS_PER_MINUTE` | no | `100` | Client-side throttle. OpenAI documents **100 requests per minute per workspace, per HTTP method and route** (listing is a separate bucket from download). Lower this if other jobs read the same workspace. 429 responses are retried honouring `Retry-After`. |
| `ANONYMIZE` | no | `false` | When `true`, sets `anonymize` on the Nebuly payload |
| `CSV_EXPORT` | no | `false` | Write interactions to a CSV file instead of POSTing to Nebuly |
| `CSV_EXPORT_PATH` | no | `./interactions.csv` | CSV output file used when `CSV_EXPORT=true` |
| `INTERACTION_IDLE_MINUTES` | no | `30` | Close open chat/Codex turns after this idle window |
| `CODEX_COST_WAIT_HOURS` | no | `4` | Wait for a matching `CODEX_TURN` row before emitting Codex with cost. `0` skips `CODEX_TURN` listing entirely. |
| `ENTRA_FETCH` | no | `false` | Live Microsoft Graph directory fetch at startup (`poetry install --with entra`). Mutually exclusive with `ENTRA_EXTRACT_PATH`. |
| `ENTRA_EXTRACT_PATH` | no | none | Pre-exported Entra JSON from [microsoft_entra](../microsoft_entra/README.md) |
| `AZURE_TENANT_ID` | if `ENTRA_FETCH` | none | Entra tenant id |
| `AZURE_CLIENT_ID` | if `ENTRA_FETCH` | none | App registration client id |
| `AZURE_CLIENT_SECRET` | if `ENTRA_FETCH` | none | Client secret |

### CLI flags

| Flag | Default | Description |
| ---- | ------- | ----------- |
| `--from-date` | now − 30 days | ISO backfill start for the ingest `after` cursor on first run |
| `--to-date` | none | Upper bound for file **listing** (`before=` on the Compliance API) |
| `--sources` | `chats,codex` | Comma-separated: `chats` (messages + app logs), `codex` |
| `--cache-dir` | `./.cache` | SQLite state directory |
| `--dry-run` | off | Build payloads without POSTing; in-memory SQLite only |
| `--verbose` | off | Debug logging |

## Data sources

| Source | Compliance `event_type` | Processing |
| ------ | ----------------------- | ---------- |
| `chats` | `CONVERSATION_MESSAGE`, `APP_LOG` | Rows stored in SQLite; chat interactions emitted when closed |
| `codex` | `CODEX_LOG`, optionally `CODEX_TURN` | Events stored and assembled per session; cost/tags from `CODEX_TURN` when available |

Listing uses `GET …/logs?event_type=&after=&before=&limit=` (max 100) with cursor `last_end_time`. Each file is immutable JSONL downloaded via `GET …/logs/{id}` (**307** redirect to a short-lived URL; the client follows redirects and omits auth on cross-origin targets).

## Field mapping (Nebuly v3 payload)

Each POST body has `{ interaction, traces, user_feedback, anonymize }`.

### Chat (`chats`)

| Nebuly field | Source |
| ------------ | ------ |
| `interaction.conversation_id` | `conversation.id` |
| `interaction.input` / `output` | User message / joined assistant chain |
| `interaction.time_start` / `time_end` | User / last assistant `message.created_at` (falls back to envelope `timestamp`) |
| `interaction.end_user` | `actor.user_id` |
| `interaction.tags` | Assistants' tools/skills, conversation metadata, Entra segments |
| `traces` | `APP_LOG` request/response pairs in the interaction window plus an LLM trace |
| `traces[].input_tokens` (LLM trace) | The final assistant reply’s `message.token_usage.input_tokens` minus verified `cached_input_tokens` once. Keep the full input when reads are unknown. Omit input when the total is missing, invalid or smaller than the verified reads. |
| `traces[].cache_read_input_tokens` (LLM trace) | The same reply’s `cached_input_tokens`, including zero. Keep verified reads even if the total is unusable. Missing or invalid reads are `null`. |
| `traces[].cache_write_input_tokens` (LLM trace) | Always `null`. Chat messages have no verified write count. |
| `traces[].output_tokens` (LLM trace) | Forward the same reply’s reported output, including zero. Do not add reasoning tokens. Omit unreported output. |
| `user_feedback` | Inferred `regenerate` / `edit` slugs from the message tree (see limitations) |

[OpenAI’s conversation message reference](https://admin.openai.com/public/admin/api-reference#tag/Conversation%20Messages) describes optional Office add-in usage that can be partial after a worker handoff. We assume input includes cache reads. For example, 10,000 input tokens with 8,500 reads become 1,500 remaining input tokens and 8,500 reads. Never fill gaps from earlier replies or tools. Messages without usage keep both cache counts null and omit input and output counts.

Interaction key: user `message.id`. Closed when a later user message exists in the thread or when the last assistant message is older than `INTERACTION_IDLE_MINUTES`. Duplicate `message.id` rows update the stored snapshot when the envelope timestamp is newer.

### Codex (`codex`)

| Nebuly field | Source |
| ------------ | ------ |
| `interaction.conversation_id` | `event_details.session_id` |
| `interaction.input` / `output` | `PROMPT_SENT` prompt / joined non-error `PROMPT_RESPONSE_RECEIVED` texts |
| `interaction.time_start` / `time_end` | Prompt timestamp / last response or tool event |
| `interaction.end_user` | `actor.user_id` |
| `traces[].cost` (LLM trace) | Charge the matched turn’s `cost_usd` + `estimated_cost_usd` once in microdollars, including zero. Omit cost on all traces when neither amount is available. |
| `traces[].input_tokens` | With known reads, prefer explicit `uncached_input_tokens`, including zero. Otherwise subtract verified reads once from the same call’s inclusive input. With unknown reads, keep the reliable inclusive input, including any unclassified tokens. If the total is unavailable or smaller than the known components, retain only reliable counts. |
| `traces[].cache_read_input_tokens` | For one responding model, prefer the matched turn’s `cached_input_tokens`, including zero. For multiple models, use successful responses and fill gaps from the turn as described below. Resolve repeated snapshots by model and `call_id` (or `event_id` if missing) before grouping. Conflicting counters stay unknown. |
| `traces[].cache_write_input_tokens` (LLM trace) | `null` because the mapped Codex events supply no separate write count |
| `traces` | One LLM trace per resolved model, at most one shared `unknown` trace, plus tool traces from `TOOL_CALL_COMPLETED` / `TOOL_CALL_FAILED`. With one responding model, prefer matched turn counters even if the model names differ. |
| `user_feedback` | Customer hooks via `build_codex_user_feedback` (no platform thumbs on Codex rows) |

For multiple responding models, the connector checks each matched turn counter separately and assigns a remainder to a model only when it is the sole possible owner. A response with an inclusive input count or a complete split already accounts for its input. If the turn omits `cached_input_tokens`, a response with only `uncached_input_tokens` can still account for some of the remaining input. Keep that share in `input_tokens` and leave unreported reads null. A missing or inconsistent total never overrides measured counts.

When several models could own a positive remainder, combine only those models in one `unknown` trace. Keep their known counts plus the remainder, with responses in order. The `models` interaction tag lists all responding models in first-seen order. For a turn with 6,000 input tokens and no reported reads, the distinction matters.

| Model A | Model B | Published input |
| --- | --- | --- |
| 1,000 uncached only | 500 uncached only or no counts | `unknown` gets 6,000, reads null |
| 1,000 inclusive | 500 uncached only | A keeps 1,000 and B gets 5,000, reads null for both |

OpenAI reports a single turn cost. For multiple models, the connector puts that amount on the model named by the turn or, if there is no match, the first successful response model. If that model belongs to the shared group, its cost follows the `unknown` trace. Other traces receive zero to prevent additional estimates. This preserves the supplied total. The per-model amounts reflect this attribution rule and cannot establish what each model actually cost. Without a supplied cost, an `unknown` trace has no model-specific rate for estimation.

Interaction key: `PROMPT_SENT.event_id`. Rows are ingested from `PROMPT_SENT`, `PROMPT_RESPONSE_RECEIVED`, and tool call events; legacy single-row `PROMPT_RESPONSE_RECEIVED` blobs with both prompt and response are still accepted.

## CSV export

Set `CSV_EXPORT=true` to write each interaction to `CSV_EXPORT_PATH` instead of sending it to Nebuly. One column per Nebuly interaction field (`conversation_id`, `end_user`, `team`, `market`, `tenure`, `time_start`, `time_end`, `input`, `output`, `hide_content`) plus `tags`, `traces` and `user_feedback` as JSON strings, and `anonymize`. `team`, `market` and `tenure` are filled when Entra is enabled.

- Rows are appended, so repeated runs extend the same file. The header is written only when the file is new or empty. Appending to a CSV produced by an older version with a different header mixes headers, so start a new file.
- CSV runs keep their own state (the cache key includes the CSV path), so exporting to CSV never marks anything as already sent to Nebuly, and a new `CSV_EXPORT_PATH` is exported from scratch. Log files are downloaded again if both modes cover the same range.
- Re-sends after a partial failure can produce duplicate rows in the CSV.
- `--dry-run` still takes precedence: nothing is written.

```bash
CSV_EXPORT=true poetry run python -m openai_compliance_sync --from-date 2026-06-01 --to-date 2026-06-23
```

## Customizing the payload

Edit `openai_compliance_sync/user_defined.py`:

| Function | Purpose |
| -------- | ------- |
| `build_chat_tags` / `build_chat_traces` / `build_chat_user_feedback` | Chat interactions |
| `build_codex_tags` / `build_codex_traces` / `build_codex_user_feedback` | Codex turns |

Directory `team` / `market` / `tenure` come from Entra via `actor.user_email`, matching the Copilot integrations.

## Caching & idempotency

SQLite at `<cache-dir>/<cache-key>/compliance_store.db` (WAL). The cache key is a short hash of the Compliance base URL, the workspace id and the destination: the Nebuly endpoint and API key, or the CSV export path when `CSV_EXPORT=true`. Changing any of them starts from an empty store, so a new Nebuly project or a new CSV file receives the full range. Rotating `COMPLIANCE_API_KEY` keeps the store.

| Table | Role |
| ----- | ---- |
| `ingest_cursor` | Per `event_type` ingest watermark |
| `processed_file` | Completed log file ids |
| `chat_message` / `app_call` | Raw rows for chat assembly |
| `codex_event` / `codex_turn_record` | Codex assembly and cost join |
| `emitted_interaction` | `sent` / `rejected` per interaction key |

- **Reset:** delete the cache directory after schema changes or when reprocessing history.
- **Permanent Nebuly 4xx** (except 408/429): recorded as `rejected`, run continues.
- **Transient Compliance errors:** cursor not advanced for that source.
- **Retention:** stored rows older than 35 days are pruned after each run.
- **Cursor lag:** warning logged when ingest lags more than 7 days (30-day platform retention).

## Known limitations

### Cost and timing

- **Chat cost** is not mapped (`COSTS` is hourly per user on the org route, not per interaction).
- **Codex cost** comes from OpenAI's `CODEX_TURN` (`cost_usd` plus `estimated_cost_usd`; the credit portion is OpenAI's estimate, not an invoice line item). Turns emitted without a turn record have no `cost` (Nebuly may estimate cost on its own).
- **Codex latency:** see the note at the top of this README.

### Feedback

- Explicit thumbs ratings exist in `AUDIT_LOG` only and are **not** mapped to Nebuly.
- **`regenerate`** and **`edit`** are inferred from the message tree (`regenerate` when multiple assistant siblings exist; `edit` when a user message has an earlier user sibling with the same parent). Regenerations that happen **after** an interaction was already sent are not reflected retroactively.

### Data coverage

- `APP_LOG` has no call id; each response pairs with the latest unmatched request in the same conversation and app (a failed call leaves an earlier request unpaired with empty retrieval outputs).
- Codex **tool outputs** are not present in compliance logs; tool traces carry inputs only.
- Codex **`APP_MCP_*`** tool calls are not mapped (no session link in logs).
- Codex turns with **no `PROMPT_SENT`** event in the stream cannot be assembled and are skipped.
- Codex turns with errors or empty prompt/output after assembly are skipped.
- Hidden system prompts and reasoning content are not exported.
- Workspace agents (`CUSTOM_AGENTS_LOG`) are not mapped.
- `APP_LOG` calls that arrive after a chat interaction closes are not attached to that interaction.
- Enterprise and Edu workspaces only.
- Compliance retention is about 30 days; run at least daily (hourly recommended).
- Team, market, and tenure tags require the Entra join.

## Running

```bash
poetry run python -m openai_compliance_sync
poetry run python -m openai_compliance_sync --sources chats
poetry run python -m openai_compliance_sync --dry-run --verbose
```

## Tests

```bash
poetry run pytest -q
```
