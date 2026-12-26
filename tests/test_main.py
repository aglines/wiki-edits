"""Command-line entry point: mode selection, overrides and exit codes."""
import sys
from unittest.mock import patch

import pytest

import main as cli
from wiki_pipeline.utils import ConfigError


@pytest.fixture
def run(monkeypatch):
    """Run main() with the given arguments and every mode mocked out."""
    config = {'project_id': 'env-project', 'region': 'env-region', 'topic': 'env-topic'}
    with patch.object(cli, 'setup_logging'), \
            patch.object(cli, 'validate_config', return_value=config) as validate, \
            patch.object(cli, 'run_local_pipeline') as local, \
            patch.object(cli, 'run_dataflow_pipeline') as dataflow, \
            patch.object(cli, 'WikimediaStreamer') as streamer:

        def _run(*args):
            monkeypatch.setattr(sys, 'argv', ['main.py', *args])
            cli.main()

        _run.validate, _run.local, _run.dataflow, _run.streamer = validate, local, dataflow, streamer
        yield _run


def test_local_mode(run):
    run('local', '--max-events', '50')
    run.local.assert_called_once_with(50)
    run.dataflow.assert_not_called()


def test_stream_mode(run):
    run('stream', '--max-events', '100')
    run.streamer.assert_called_once_with('env-project', 'env-topic')
    run.streamer.return_value.stream_to_pubsub.assert_called_once_with(100)


def test_default_mode_is_dataflow_and_flags_override_env(run):
    run('--project', 'cli-project')
    [config] = run.dataflow.call_args.args
    assert (config['project_id'], config['region']) == ('cli-project', 'env-region')


def test_failures_exit_nonzero(run):
    run.validate.side_effect = ConfigError('missing')
    with pytest.raises(SystemExit) as exc_info:
        run('local')
    assert exc_info.value.code == 1
