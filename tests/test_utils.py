"""Configuration, boolean cleanup and the streaming time limit."""
import os
import signal
from unittest.mock import patch

import pytest

from wiki_pipeline.utils import (
    ConfigError,
    TimeoutContext,
    TimeoutError,
    clean_boolean_field,
    get_output_table,
    validate_config,
)

ENV = {
    'GCP_PROJECT_ID': 'proj',
    'GCP_REGION': 'us-central1',
    'PUBSUB_TOPIC': 'projects/proj/topics/t',
    'PUBSUB_SUBSCRIPTION': 'projects/proj/subscriptions/s',
    'GCS_TEMP_LOCATION': 'gs://bucket/temp',
    'DATAFLOW_JOB_NAME': 'wiki-edits',
    'BIGQUERY_OUTPUT_TABLE': 'proj.dataset.table',
}


def test_config_reads_env_and_fills_defaults():
    with patch.dict(os.environ, {**ENV, 'DATAFLOW_MAX_WORKERS': '5'}, clear=True):
        config = validate_config()
    assert config['output_table'] == 'proj.dataset.table'
    assert config['max_workers'] == '5'
    assert config['num_workers'] == '2'


def test_config_error_names_every_missing_variable():
    """Blank counts as missing."""
    env = {**ENV, 'PUBSUB_TOPIC': '  '}
    del env['GCP_REGION']
    with patch.dict(os.environ, env, clear=True), pytest.raises(ConfigError) as exc_info:
        validate_config()
    message = str(exc_info.value)
    assert 'PUBSUB_TOPIC' in message and 'GCP_REGION' in message
    assert 'GCP_PROJECT_ID' not in message


def test_output_table_splits_into_parts():
    with patch.dict(os.environ, ENV, clear=True):
        assert get_output_table() == ('proj', 'dataset', 'table')


@pytest.mark.parametrize('value', ['', 'dataset.table', 'proj:dataset.table', 'proj..table'])
def test_output_table_rejects_bad_format(value):
    with patch.dict(os.environ, {'BIGQUERY_OUTPUT_TABLE': value}, clear=True):
        with pytest.raises(ConfigError):
            get_output_table()


@pytest.mark.parametrize('row, expected', [
    ({'minor': 1}, {'minor': True}),
    ({'minor': None}, {'minor': False}),
    ({'other': 1}, {'other': 1}),  # log events have no 'minor' field
])
def test_clean_boolean_field(row, expected):
    result = clean_boolean_field(row, 'minor')
    assert result == expected
    assert type(result.get('minor')) is type(expected.get('minor'))


def test_timeout_sets_alarm_then_cleans_up():
    original = signal.getsignal(signal.SIGALRM)
    with TimeoutContext(hours=2):
        assert signal.alarm(0) == pytest.approx(7200, abs=1)  # returns the seconds left
        with pytest.raises(TimeoutError):
            signal.raise_signal(signal.SIGALRM)
    assert signal.alarm(0) == 0
    assert signal.getsignal(signal.SIGALRM) == original
