"""Beam transforms: decoding, field extraction, AI flagging and validation routing."""
import json
from unittest.mock import patch

import pytest
from apache_beam.io.gcp.pubsub import PubsubMessage
from apache_beam.pvalue import TaggedOutput

from wiki_pipeline.transforms.extractors import get_all_fields
from wiki_pipeline.transforms.filters import AIContentMonitor, AllEvents, MediaFilter
from wiki_pipeline.transforms.validation import ValidationTransform
from wiki_pipeline.version import DETECTION_RULE_VERSION


def decode(data: bytes) -> list:
    return list(AllEvents().process(PubsubMessage(data=data, attributes={})))


def test_all_events_passes_valid_event(edit_event):
    assert decode(json.dumps(edit_event).encode()) == [edit_event]


def test_all_events_drops_canary(edit_event):
    """Wikimedia sends synthetic 'canary' events to monitor the stream."""
    edit_event['meta']['domain'] = 'canary'
    assert decode(json.dumps(edit_event).encode()) == []


@pytest.mark.parametrize('data', [b'not json', b'\xff\xfe', b'{"type": "edit"}'])
def test_all_events_drops_malformed_messages(data):
    assert decode(data) == []


def test_media_filter_strips_log_params_from_files_only():
    media = {'namespace': 6, 'title': 'File:Example.jpg', 'log_params': {'big': 'blob'}}
    article = {'namespace': 0, 'title': 'Example', 'log_params': {'big': 'blob'}}
    assert list(MediaFilter().process(media)) == [{'namespace': 6, 'title': 'File:Example.jpg'}]
    assert list(MediaFilter().process(article)) == [article]


def test_edit_event_maps_to_table_columns(edit_event):
    assert get_all_fields(edit_event) == {
        'evt_id': 'test-event-123',
        'type': 'edit',
        'title': 'Test Article',
        'user': 'TestUser',
        'bot': False,
        'dt_user': '2023-01-01T12:00:00Z',
        'dt_server': 1672574400,
        'domain': 'en.wikipedia.org',
        'ns': 0,
        'wiki': 'enwiki',
        'srv_name': 'en.wikipedia.org',
        'srv_url': 'https://en.wikipedia.org',
        'minor': True,
        'patrolled': False,
        'len_old': 100,
        'len_new': 150,
        'rev_old': 12345,
        'rev_new': 12346,
        'comment': 'Test edit',
        'parsed_comment': '<em>Test edit</em>',
    }


def test_log_event_gets_log_columns_not_edit_columns(edit_event):
    edit_event.update(type='log', log_type='block', log_action='block', log_id=7)
    fields = get_all_fields(edit_event)
    assert (fields['log_type'], fields['log_action'], fields['log_id']) == ('block', 'block', 7)
    assert 'len_old' not in fields


def test_event_without_meta_extracts_to_none():
    assert get_all_fields({'type': 'edit'}) is None


def test_monitor_passes_clean_edit_through(edit_event):
    row = get_all_fields(edit_event)
    assert list(AIContentMonitor().process(row)) == [row]
    assert 'ai_flags' not in row


def test_monitor_routes_flagged_edit_to_side_output(edit_event):
    """A flagged edit goes to the ai_events output and stays in the main one."""
    edit_event['comment'] = 'As an AI language model, I cannot help'
    side, main = AIContentMonitor().process(get_all_fields(edit_event))

    assert isinstance(side, TaggedOutput) and side.tag == 'ai_events'
    assert side.value['event_id'] == 'test-event-123'
    assert side.value['rule_version'] == DETECTION_RULE_VERSION
    assert side.value['ai_flags'] == {'prompt_refusal': True}
    assert main['evt_id'] == 'test-event-123'
    assert main['ai_flags'] == {'prompt_refusal': True}


def test_monitor_checks_parsed_comment(edit_event):
    edit_event['parsedcomment'] = 'I hope this helps'
    side, _ = AIContentMonitor().process(get_all_fields(edit_event))
    assert side.value['ai_flags'] == {'collaborative_communication': True}


def test_monitor_keeps_edit_when_detection_fails(edit_event):
    row = get_all_fields(edit_event)
    with patch.object(AIContentMonitor, '_detect_ai_indicators_static', side_effect=RuntimeError):
        assert list(AIContentMonitor().process(row)) == [row]


def test_validation_routes_valid_row(edit_event):
    row = get_all_fields(edit_event)
    [output] = ValidationTransform().process(row)
    assert (output.tag, output.value) == ('valid', row)


@pytest.mark.parametrize('row, category', [
    ({'type': 'edit', 'domain': 'en.wikipedia.org'}, 'MISSING_REQUIRED_FIELD'),
    ({'evt_id': '1', 'type': 'edit', 'domain': 'en.wikipedia.org', 'ns': 'x'}, 'TYPE_MISMATCH'),
    (None, 'OTHER'),  # get_all_fields returns None when extraction fails
])
def test_validation_routes_bad_row_to_dead_letter(row, category):
    [output] = ValidationTransform().process(row)
    assert output.tag == 'invalid'
    assert output.value['_error_category'] == category
