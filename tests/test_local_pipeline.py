"""End-to-end run of the local pipeline on Beam's DirectRunner."""
import json

from pipeline.local_testing import run_local_pipeline


def test_local_pipeline_writes_one_row_per_event(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    run_local_pipeline(max_events=5)

    lines = [line for f in (tmp_path / 'output').glob('*.jsonl') for line in f.read_text().splitlines()]
    rows = [json.loads(line) for line in lines]
    assert sorted(row['evt_id'] for row in rows) == [f'event-{i}' for i in range(5)]
    assert all(row['type'] == 'edit' and row['domain'] == 'en.wikipedia.org' for row in rows)
