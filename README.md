# to-braintrust

Migrate datasets, experiments, and logs from Opik, Langfuse, LangSmith, or
Arize into Braintrust. The migrator runs inside your infrastructure and writes
only to the Braintrust destination you configure; source data never passes
through a hosted migration service.

## Prerequisites

- Python 3.13 and [`uv`](https://docs.astral.sh/uv/)
- Braintrust CLI 0.36.0 or newer
- Read credentials for the selected source and write credentials for Braintrust

Install the Braintrust CLI if it is not already available:

```bash
curl -fsSL https://bt.dev/cli/install.sh | bash
bt --version
```

The checked-in `.python-version` lets `uv` select Python 3.13 automatically.

```bash
uv sync
cp .env.example .env
uv run to-braintrust langfuse --dry-run
uv run to-braintrust langfuse --start 2026-01-01
```

The CLI intentionally has no migration subcommand: `to-braintrust <source>` is
the complete common path.

## Supported sources

| Source | Datasets | Experiments | Logs | Configurable API host |
|---|---:|---:|---:|---:|
| Opik | ✓ | ✓ | ✓ | ✓ |
| Langfuse | ✓ | ✓ (v4+) | ✓ | ✓ |
| LangSmith | ✓ | ✓ | ✓ | ✓ |
| Arize | ✓ | ✓ | ✓ | ✓ |

Source-specific IDs, metadata, token usage, costs, timing, hierarchy, errors,
and numeric scores are retained wherever the source API exposes them.
Datasets become Braintrust datasets, experiment runs become Braintrust
experiments, and traces/runs/observations/spans become Braintrust root and
child spans. Numeric feedback in `[0, 1]` becomes a Braintrust score; other
numeric measurements become metrics, while comments, labels, and source
details remain in source-namespaced metadata. Categorical feedback is retained
as a scorer span with its original value rather than being coerced into a
numeric score.

## Tags

Source tags become native Braintrust tags rather than metadata, mapped one to
one and normalized into a single list per row: blanks and repeats are dropped,
and Arize's JSON-encoded `tag.tags` attribute is decoded. Because each platform
tags different things, tags land wherever the source actually applied them.

| Source | Tags come from | Where they land in Braintrust |
|---|---|---|
| Opik | `tags` on traces, spans, dataset items, and experiments | Root span, child span, dataset record, and the experiment object |
| Langfuse | `tags` on traces, denormalized by the API onto each observation | Trace root span only, since the tags belong to the trace |
| LangSmith | `tags` on every run; `metadata.dataset_split` on examples | The span that was tagged; dataset records for splits |
| Arize | OpenInference `tag.tags` span attribute | The span that was tagged |

Experiment rows additionally inherit the tags of the dataset row they evaluated,
which is what Braintrust's own eval framework does when it puts a dataset row's
tags on the eval span. A row's own tags are merged with the inherited ones, and
inheritance stops at the row's root span rather than reaching its task and scorer
children.

Braintrust aggregates a trace's span tags for display at the trace level, so
tags applied deep in a trace stay discoverable from its root. Tags are shared
project settings, so add the migrated tag names in the destination project's tag
settings to control their color and description.

Object-level tags are the exception. Opik tags experiments as objects, and those
tags belong to no row, so they are applied through Braintrust's REST API once
the destination object exists rather than through `bt sync`, which writes only
rows. That means they need `BRAINTRUST_API_KEY`: a `bt` login profile alone
cannot authenticate them. Objects that received no rows are skipped, and the
tags reapply on a resumed run even when the rows themselves are already
checkpointed. The patch replaces the object's tag list, so tags added by hand in
Braintrust on a migrated experiment are overwritten.

No source currently tags datasets as objects, and Langfuse and Arize have no tag
list on dataset rows or experiment objects at all; those columns are empty
because the platform has nothing to migrate, not because the mapping skips them.

## Dataset row links

Every experiment row records which dataset row it evaluated, in the same
`origin` reference Braintrust's own eval framework writes. That powers "go to
origin" from an experiment row and the dataset-row activity view, which shows one
test case's output and scores across every experiment that ran it.

| Source | Experiment row identifies its dataset row by |
|---|---|
| Opik | `dataset_item_id` on the experiment result |
| Langfuse | `experimentItemId`, which is the dataset item rather than the experiment item's own row |
| LangSmith | `reference_example_id` on the root run |
| Arize | `example_id` on the experiment run |

The link needs the destination dataset's Braintrust ID, so it is resolved after
that dataset's rows are uploaded and stamped on during streaming. Migrating
experiments without their dataset therefore cannot produce links, and the run
says so rather than writing a reference that resolves to nothing. Selecting
`--resources datasets,experiments` together is what enables the feature. The link
is placed on the row's root span only, matching Braintrust, which aggregates
scores from child scorer spans for display.

## Extraction routes

The default `--extract auto` chooses the fastest complete route separately for
each selected resource and prints that choice before migration begins. No
provider-specific page-size or transport tuning is required.

| Source | Accelerated route | Automatic behavior |
|---|---|---|
| Arize | Arrow Flight to Parquet | Used for logs on Arize Cloud. The space ID is discovered from the catalog; `ARIZE_SPACE_ID` is not required. Datasets and experiments use their APIs. |
| LangSmith | Managed Parquet export to S3-compatible storage | Used for logs and experiment runs when exactly one configured destination is readable with local storage credentials. Dataset examples use the API, including expected values needed by experiments. |
| Langfuse | Enriched-observation and score files from completed manifests | Used for logs when a readable, sufficiently complete Parquet integration is available. The API fills history or live-tail gaps caused by the export schedule. Datasets and experiments use their APIs. |
| Opik | API | Uses the provider's documented maximum page sizes. |

Use `--extract api` for the universally available route. Use `--extract bulk`
to require an accelerated route and fail during preflight if the selected
resources or storage access cannot support it; this prevents silent partial
migrations. Changing routes while a resource has an active checkpoint is
rejected, because API and file cursors are not interchangeable.

LangSmith and Langfuse write exports into customer-owned object storage. The
migrator needs list/read access through the standard local cloud credential
chain; provider-stored write credentials are deliberately not returned by
their APIs. LangSmith automatically selects a sole destination, or accepts
`LANGSMITH_BULK_EXPORT_DESTINATION_ID` when several exist. Langfuse can discover
an integration with an organization-scoped key; alternatively,
`LANGFUSE_BLOB_EXPORT_URI` can point at its configured prefix. These features
remain optional: `auto` falls back to the API when an export is unavailable.

See the provider documentation for [LangSmith bulk exports](https://docs.langchain.com/langsmith/data-export),
[Langfuse blob exports](https://langfuse.com/docs/api-and-data-platform/features/export-to-blob-storage),
and [Arize span exports](https://arize.com/docs/api-clients/python/version-8/client-resources/spans).

## How it scales

API extraction never downloads a complete resource before uploading it:

```text
source page → map one event at a time → rolling NDJSON → bt sync → checkpoint
```

- Each connector uses the source's native bulk pagination, including opaque
  cursors where available.
- Events are serialized once into rolling staging files. A large source page
  is split between events at the partition target.
- Ready partitions live on disk, not in memory.
- Extraction overlaps `bt sync`, and independent resources run concurrently
  within automatically selected bounds.
- Checkpoints include both the source cursor and the event offset within that
  page.
- Retries honor `Retry-After`, use jittered exponential backoff, and coordinate
  request concurrency.
- LangSmith run exports are automatically divided into contiguous seven-day
  windows. Requests across concurrent resources share proactive pacing at the
  source's higher short-window limit, while each window and API cursor is
  checkpointed for exact resume.
- Stable destination IDs make safe replay idempotent.
- File-based routes stream provider output to resumable Parquet caches under
  the state directory, then read bounded row groups instead of materializing a
  complete DataFrame. Completed files are reused after interruption.

The automatic page target uses each bulk endpoint's documented maximum:
2,000 for Opik, 1,000 for Langfuse v2 observations, 100 for LangSmith, and
500 for Arize spans, dataset examples, and experiment runs. Arize catalog
endpoints are capped independently at 100. Langfuse's numbered dataset
endpoints and its experiment and score endpoints are also capped at 100.

Only one source response page and one event being serialized must fit in
memory. Rolling partition disk usage is bounded by active and buffered
partitions. LangSmith and Arize additionally maintain a compact SQLite lookup
when experiment runs reference dataset examples by ID; that cache can grow
with the referenced datasets, but it remains on disk rather than in memory.

## Select and route data

Flags handle the common cases:

```bash
uv run to-braintrust langsmith \
  --projects production,staging \
  --resources logs,experiments \
  --experiments candidate-v4 \
  --start 2026-01-01 \
  --end 2026-04-01
```

Send everything selected to one Braintrust project:

```bash
uv run to-braintrust arize \
  --resources all \
  --destination-project "Imported from Arize"
```

For repeatable or resource-specific routing, use a TOML file:

```bash
uv run to-braintrust --config migration.toml
```

```toml
source = "langfuse"

[selection]
resources = ["datasets", "experiments", "logs"]
projects = ["Support Agent"]
datasets = ["support-golden", "safety"]
experiments = ["candidate-v4"]
start = "2026-01-01T00:00:00Z"
end = "2026-04-01T00:00:00Z"
tags = ["production"]

# Rules are evaluated in order. Omitted match fields are wildcards.
[[routes]]
resource = "logs"
source_project = "Support Agent"
destination_project = "Support Agent — production"

[[routes]]
resource = "datasets"
source_name = "support-golden"
destination_project = "Support Agent — evaluation"
destination_name = "golden"

[[routes]]
resource = "experiments"
destination_project = "Support Agent — evaluation"
```

See [`migration.example.toml`](migration.example.toml) for a complete template.
Use `--dry-run` to verify the resolved inventory and routes before any
Braintrust write.

## Credentials and endpoints

Set only the credentials for the selected source:

```bash
# Braintrust destination
BRAINTRUST_API_KEY=...
BRAINTRUST_URL=https://api.braintrust.dev

# Opik
OPIK_API_KEY=...
OPIK_WORKSPACE=...
OPIK_URL=https://www.comet.com/opik/api

# Langfuse project key pair
LANGFUSE_PUBLIC_KEY=...
LANGFUSE_SECRET_KEY=...
LANGFUSE_BASE_URL=https://cloud.langfuse.com
# Optional blob-prefix override when export discovery is unavailable
LANGFUSE_BLOB_EXPORT_URI=s3://bucket/configured-prefix

# LangSmith
LANGSMITH_API_KEY=...
LANGSMITH_WORKSPACE_ID=...
LANGSMITH_ENDPOINT=https://api.smith.langchain.com
# Optional if more than one export destination is configured
LANGSMITH_BULK_EXPORT_DESTINATION_ID=...

# Arize
ARIZE_API_KEY=...
ARIZE_URL=https://api.arize.com
```

The endpoint variables support regional, VPC, and self-hosted deployments.
Langfuse keys are project-scoped, so migrate one Langfuse project/key pair per
state directory. Langfuse logs and datasets support the v3 compatibility
endpoints; experiment migration requires the bulk Experiments API in Langfuse
v4. Braintrust authentication may also come from an existing authenticated
`bt` profile.

## Resume and snapshot behavior

State is stored under `.to-braintrust/<source>/` by default. Preserve this
directory when running in Docker or on a temporary machine.

Treat the state directory as sensitive. Rolling partitions and cached Parquet
exports contain source rows, and LangSmith or Arize experiment joins can leave
dataset examples in `source-cache.sqlite` for resume. Use encrypted storage,
restrict filesystem permissions, size it for the selected export window, and
remove the state directory after the migration has been verified.

When `--end` is omitted, the run start is checkpointed as a stable upper
boundary for experiments and logs. An interrupted migration therefore resumes
the same snapshot rather than including newly arriving data.

For LangSmith logs and experiments, the effective range begins at the later of
`--start` and the source project's creation/start time, then advances in
seven-day windows. No tuning flag is required. Older checkpoints containing a
raw LangSmith API cursor finish their original query unchanged; new or fresh
migrations use window-aware checkpoints automatically.

`Ctrl+C` is safe. Re-run the same command to resume. `--no-resume` ignores
importer completion markers and passes `--fresh` to `bt sync`.

## Containers and AWS

```bash
docker build -t to-braintrust .
docker run --rm --env-file .env \
  -v "$PWD/.to-braintrust:/app/.to-braintrust" \
  -v "$PWD/migration.toml:/app/migration.toml:ro" \
  to-braintrust --config migration.toml
```

The [`infra/aws`](infra/aws/) Terraform example creates an outbound-only
Graviton EC2 runner with an encrypted gp3 volume and Systems Manager access.
API keys are deliberately excluded from Terraform variables and state. This
lets customers run the migration in their own account, VPC, and
secret-management workflow. Size the attached volume for buffered partitions
plus any LangSmith or Arize dataset lookup cache.

## Advanced configuration

| Flag | Default | Controls |
|---|---:|---|
| `SOURCE` argument | Config value | One of `opik`, `langfuse`, `langsmith`, or `arize`. |
| `--config PATH` | Unset | TOML selection and routing rules. Explicit flags override selection fields. |
| `--projects NAMES` | All | Exact source project or space names. Global datasets are not removed by this filter. |
| `--resources TYPES` | `all` | Comma-separated `datasets`, `experiments`, and/or `logs`. |
| `--datasets NAMES` | All | Exact dataset names. |
| `--experiments NAMES` | All | Exact experiment names. |
| `--start TIME` | No lower bound | Inclusive boundary for experiment creation, experiment rows, and log/span start time. Undated source rows are retained. |
| `--end TIME` | Run snapshot | Exclusive boundary for experiment creation, experiment rows, and log/span start time. |
| `--tags TAGS` | All | Requires every listed tag for Opik, Langfuse, and LangSmith logs. For Arize, use its native `--filter` syntax. |
| `--errors-only/--success-only` | All | Restricts logs by source error status. It composes with native LangSmith and Arize filters. |
| `--filter EXPR` | Unset | Source-native Langfuse v4, LangSmith FQL, or Arize span filter. Opik rejects this flag instead of silently ignoring it. |
| `--destination-project NAME` | Source project or `<Source> import` | Sends every selected resource to one Braintrust project unless a TOML route matches first. |
| `--state-dir PATH` | `.to-braintrust/<source>` | Checkpoints, rolling partitions, and independent `bt sync` state. |
| `--resume/--no-resume` | Resume | Reuse or restart importer and `bt sync` state. |
| `--extract MODE` | `auto` | Select `auto`, force the universally available `api` route, or require `bulk` preflight. |
| `--dry-run` | Off | Resolve inventory and routes without checking or writing Braintrust. |

| Environment variable | Effective default | Controls |
|---|---:|---|
| `BRAINTRUST_API_KEY` | Active `bt` profile | Braintrust destination authentication. |
| `BRAINTRUST_URL` / `BRAINTRUST_API_URL` | `https://api.braintrust.dev` | Braintrust API host passed to `bt sync`. |
| `OPIK_API_KEY` | Unset | Opik Cloud authentication; may be omitted when the self-hosted endpoint permits it. |
| `OPIK_WORKSPACE` | Unset | Opik Cloud workspace. |
| `OPIK_URL` | `https://www.comet.com/opik/api` | Opik Cloud or self-hosted API host. |
| `LANGFUSE_PUBLIC_KEY` | Required for Langfuse | Langfuse project public key. |
| `LANGFUSE_SECRET_KEY` | Required for Langfuse | Langfuse project secret key. |
| `LANGFUSE_BASE_URL` | `https://cloud.langfuse.com` | Langfuse region or self-hosted API host. |
| `LANGFUSE_BLOB_EXPORT_URI` | Discovered integration | Optional readable prefix override for Langfuse blob manifests. |
| `LANGSMITH_API_KEY` | Required for LangSmith | LangSmith API authentication. |
| `LANGSMITH_WORKSPACE_ID` | Key's default workspace | LangSmith workspace/tenant header. |
| `LANGSMITH_ENDPOINT` | `https://api.smith.langchain.com` | LangSmith Cloud, hybrid, or self-hosted API host. |
| `LANGSMITH_BULK_EXPORT_DESTINATION_ID` | Sole destination | Selects one destination when multiple LangSmith exports are configured. |
| `ARIZE_API_KEY` | Required for Arize | Arize API authentication. |
| `ARIZE_URL` | `https://api.arize.com` | Arize global, regional, or custom API host. |
| `TO_BRAINTRUST_TIMEOUT_SECONDS` | `60` | Per-request source HTTP timeout. |
| `TO_BRAINTRUST_RETRY_ATTEMPTS` | `8` | Total attempts for retryable source requests. |
| `TO_BRAINTRUST_PAGE_SIZE` | Source-specific | Requested source records per page, capped at the connector's supported maximum. |
| `TO_BRAINTRUST_PARTITION_BYTES` | Automatic, up to `256 MiB` | Target uncompressed NDJSON size. Only one individually oversized event can exceed it. |
| `TO_BRAINTRUST_RESOURCE_WORKERS` | `min(8, max(2, CPU/2))` | Concurrent resource jobs and source request slots. |
| `TO_BRAINTRUST_BUFFERED_PARTITIONS` | `2` | Ready partition files buffered per active resource. |
| `TO_BRAINTRUST_UPLOAD_PROCESSES` | `min(2, max(1, CPU/4))` | Concurrent `bt sync` subprocesses. |
| `TO_BRAINTRUST_BT_WORKERS` | `min(16, max(2, CPU/uploads))` | Workers passed to each `bt sync push`. |

Standard `bt` variables such as `BRAINTRUST_PROFILE`,
`BRAINTRUST_ORG_NAME`, and `BRAINTRUST_CA_CERT` are passed through to every
upload subprocess.

## Adding another source

The extension surface is intentionally small:

1. Subclass `SourceConnector` in `src/to_braintrust/sources/`.
2. Register it with `@registry.register`.
3. Return a catalog of the requested, independently migratable datasets,
   experiments, and log projects.
4. Yield cursor-aware pages containing Braintrust event dictionaries.

The connector owns credentials, API calls, pagination, and mapping, while the
shared HTTP helper supplies bounded concurrency, retries, and backoff. It does
not reimplement selection, routing, staging, upload concurrency, checkpointing,
or uploads. Fixture tests can exercise a connector without source credentials
or Braintrust access. See
[`docs/adding-a-source.md`](docs/adding-a-source.md) for a complete connector
skeleton and checklist.

## Development

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest
uv build
```

The synthetic partition benchmark is documented in
[`benchmarks/README.md`](benchmarks/README.md).
