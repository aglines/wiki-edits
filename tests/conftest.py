"""Shared fixtures."""
import os
import sys

import pytest

# Add src to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))


@pytest.fixture
def edit_event():
    """A raw edit event, shaped like the Wikimedia recentchange stream."""
    return {
        'meta': {
            'id': 'test-event-123',
            'dt': '2023-01-01T12:00:00Z',
            'domain': 'en.wikipedia.org',
        },
        'type': 'edit',
        'title': 'Test Article',
        'user': 'TestUser',
        'bot': False,
        'timestamp': 1672574400,
        'namespace': 0,
        'wiki': 'enwiki',
        'server_name': 'en.wikipedia.org',
        'server_url': 'https://en.wikipedia.org',
        'minor': True,
        'patrolled': False,
        'length': {'old': 100, 'new': 150},
        'revision': {'old': 12345, 'new': 12346},
        'comment': 'Test edit',
        'parsedcomment': '<em>Test edit</em>',
    }
