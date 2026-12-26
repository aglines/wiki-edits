"""Wikimedia to Pub/Sub ingestion, with the network and Pub/Sub mocked."""
import json
from unittest.mock import MagicMock, patch

import pytest
import requests

from pipeline.streaming import WikimediaStreamer

TOPIC = 'projects/test/topics/test'


@pytest.fixture
def streamer():
    with patch('pipeline.streaming.pubsub_v1.PublisherClient'):
        streamer = WikimediaStreamer('test', TOPIC)
    streamer.session = MagicMock()
    with patch('pipeline.streaming.time.sleep') as sleep:
        streamer.sleep = sleep
        yield streamer


def response(*lines):
    return MagicMock(iter_lines=MagicMock(return_value=list(lines)))


def sse(event_id, domain='en.wikipedia.org'):
    return 'data: ' + json.dumps({'meta': {'id': event_id, 'domain': domain}, 'type': 'edit'})


def published_ids(streamer):
    calls = streamer.publisher.publish.call_args_list
    assert all(call.args[0] == TOPIC for call in calls)
    return [json.loads(call.args[1])['meta']['id'] for call in calls]


def test_stops_at_max_events(streamer):
    streamer.session.get.return_value = response(sse('1'), sse('2'), sse('3'))
    streamer.stream_to_pubsub(max_events=2)
    assert published_ids(streamer) == ['1', '2']


def test_skips_canaries_bad_json_and_non_data_lines(streamer):
    streamer.session.get.return_value = response(
        '', 'event: message', 'data: ', 'data: not json', sse('canary', 'canary'), sse('1'))
    streamer.stream_to_pubsub(max_events=1)
    assert published_ids(streamer) == ['1']


def test_reconnects_after_connection_error(streamer):
    streamer.session.get.side_effect = [requests.ConnectionError(), response(sse('1'))]
    streamer.stream_to_pubsub(max_events=1)
    assert published_ids(streamer) == ['1']


def test_gives_up_after_max_retries_with_exponential_backoff(streamer):
    streamer.session.get.side_effect = requests.ConnectionError()
    with pytest.raises(requests.ConnectionError):
        streamer.stream_to_pubsub()
    assert streamer.session.get.call_count == 5
    assert [call.args[0] for call in streamer.sleep.call_args_list] == [1, 2, 4, 8]


def test_backoff_is_capped_at_a_minute(streamer):
    streamer._wait_with_backoff(10)
    streamer.sleep.assert_called_once_with(60)
