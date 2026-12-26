# Wikipedia Edit Stream Pipeline

Developed in a private repository and published here in January 2026, so the commit history starts at publication.

A streaming pipeline that reads live Wikipedia edits, flags edit comments and titles containing phrases or formatting typical of AI-generated text, and stores the results in BigQuery. Built with Apache Beam, Google Cloud Dataflow, Pub/Sub and Python.

This is a data engineering project, not a validated AI detector. See [Limitations](#limitations).

## Architecture

```mermaid
graph LR
    A[Wikimedia<br/>event stream] -->|streaming.py| B[Pub/Sub]
    B -->|processing.py| C[Beam pipeline<br/>on Dataflow]
    C -->|valid edits| D[(Main table)]
    C -->|flagged edits| E[(AI events table)]
    C -->|failed validation| F[(Dead letter table)]
```

- **Ingestion** reads Wikimedia's server-sent events and publishes them to Pub/Sub, retrying failed connections with exponential backoff.
- **Processing** drops malformed and synthetic events, extracts fields, applies the detection rules and validates each row against the BigQuery schema.
- **Flagged edits** go to their own table through a Beam side output, and also stay in the main table.
- **Invalid rows** go to a dead letter table with the error category, details and original payload, so they can be debugged.

I ran it intermittently on about 1M events, of which about 12K were flagged.

## Detection rules

There are 11 rules, based on Wikipedia's [Signs of AI writing](https://en.wikipedia.org/wiki/Wikipedia:Signs_of_AI_writing):

- **Direct artifacts:** ChatGPT URLs and attribution data, prompt refusals, knowledge cutoff disclaimers
- **Formatting:** Markdown instead of wikitext, emoji, unfilled placeholders, em dash density
- **Phrasing:** chatbot pleasantries, promotional language, inflated importance

Phrases and patterns live in [`detection_patterns.json`](src/wiki_pipeline/detection_patterns.json). Each flagged row records the rule version that flagged it.

## Limitations

- **The rules are unvalidated.** There was no labelled data to compare against, so precision and recall are unknown. The original dataset no longer exists, so its flags can't be checked retrospectively. A flag means a pattern matched, not that AI wrote the text.
- **The em dash rule over-triggers.** Its threshold is more than 2 per 1,000 characters, so a single em dash in a short edit comment is enough.
- **The sample is biased.** Running continuously was too expensive, so the data over-represents certain hours, regions and editors. It can't support claims about how common AI writing is on Wikipedia.
- **False positives affect real people.** Marcus Olang's [I'm Kenyan. I Don't Write Like ChatGPT](https://marcusolang.substack.com/p/im-kenyan-i-dont-write-like-chatgpt) shows how these signals catch human writers. Flags should not be used to judge individual editors.

The main lesson for me: a pipeline that works reliably is not the same as a pipeline that proves something.

## Running it

You need [uv](https://github.com/astral-sh/uv) and Python 3.11 or 3.12. The pinned Beam version does not import on 3.13.

```bash
git clone https://github.com/aglines/wiki-edits.git
cd wiki-edits
uv sync --python 3.11 --extra dev
cp .env.example .env
```

**Locally**, with generated sample events and no Google Cloud account. This covers filtering and field extraction, and writes to `output/`:

```bash
uv run main.py local --max-events 20
```

**On Google Cloud**, with the Pub/Sub, Dataflow and BigQuery APIs enabled and your own values in `.env`:

```bash
uv run python scripts/setup/setup_pubsub.py    # create topic and subscription
uv run python scripts/setup/setup_tables.py    # create BigQuery tables
uv run main.py stream --max-events 1000        # Wikimedia to Pub/Sub
uv run main.py pipeline                        # start the Dataflow job
```

The Dataflow job is billed until you stop it. `DATAFLOW_MAX_WORKERS` in `.env` caps autoscaling.

[`examples/query_results.sql`](examples/query_results.sql) has queries for exploring the results.

## Tests

```bash
uv run pytest
```

| File | Covers |
|------|--------|
| `test_ai_detection.py` | Each rule fires on its own example; ordinary comments stay unflagged |
| `test_transforms.py` | Decoding, field extraction, routing to the flagged and dead letter outputs |
| `test_schema.py` | Message and row validation, dead letter records, schema consistency |
| `test_streaming.py` | Event limits, skipped events, reconnection and backoff |
| `test_local_pipeline.py` | End-to-end run on Beam's local runner |
| `test_main.py`, `test_utils.py` | Command line, configuration, time limit |

Google Cloud and the network are mocked, so the Dataflow job itself and the BigQuery table migrations are not covered.

## More

- [CONTRIBUTING.md](CONTRIBUTING.md): development guidelines
- [LICENSE](LICENSE): MIT
