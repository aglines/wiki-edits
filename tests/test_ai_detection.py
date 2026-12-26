"""Detection rules: what each rule flags, and what must stay unflagged."""
from unittest.mock import patch

import pytest

from wiki_pipeline.ai_detection import (
    detect_ai_indicators,
    get_patterns,
    load_detection_patterns,
)
from wiki_pipeline.version import DETECTION_RULE_VERSION


@pytest.mark.parametrize('rule, comment', [
    ('chatgpt_artifacts', 'See https://example.com?utm_source=chatgpt.com'),
    ('chatgpt_attribution', '{"attribution":{"attributableIndex":"0-1"}}'),
    ('prompt_refusal', 'As an AI language model, I cannot help'),
    ('emoji_in_headings', '🧠 Overview'),
    ('placeholder_templates', "Added [entertainer's name] to the cast"),
    ('knowledge_cutoff_disclaimers', 'Correct up to my last training update'),
    ('collaborative_communication', 'I hope this helps'),
    ('markdown_syntax', 'Added **bold text**'),
    ('excessive_em_dashes', 'A test — and another — and more'),
    ('promotional_language', 'A village nestled in the hills'),
    ('importance_emphasis', 'It plays a vital role in the region'),
])
def test_each_rule_fires_alone(rule, comment):
    """Exact match, so a rule that starts firing on another's text also fails."""
    assert detect_ai_indicators({'comment': comment}) == {rule: True}


@pytest.mark.parametrize('comment', [
    'Fixed typo in introduction',
    "Reverted 2 edits by [[User:Example]]; see talk page #3",
    "Made '''title''' bold",
    None,
])
def test_ordinary_comments_are_not_flagged(comment):
    assert detect_ai_indicators({'comment': comment, 'title': 'Test Article'}) == {}


def test_pattern_does_not_match_across_fields():
    """parsed_comment repeats comment, so a lone '**' appears twice."""
    assert detect_ai_indicators({'comment': 'a ** b', 'parsed_comment': 'a ** b'}) == {}


def test_em_dash_rule_uses_density_not_presence():
    """The threshold is 2 per 1,000 characters."""
    assert detect_ai_indicators({'comment': 'a' * 1000 + '—'}) == {}


def test_missing_pattern_file_disables_rules_instead_of_crashing():
    load_detection_patterns.cache_clear()
    try:
        with patch('builtins.open', side_effect=FileNotFoundError):
            assert detect_ai_indicators({'comment': 'I hope this helps'}) == {}
    finally:
        # The empty result is cached; clear it so later tests see the real rules.
        load_detection_patterns.cache_clear()


def test_pattern_file_version_matches_code():
    """Flagged rows store the code's version, so the two must not drift."""
    assert load_detection_patterns()['version'] == DETECTION_RULE_VERSION


def test_phrases_are_lowercase():
    """Text is lowercased before matching, so an uppercase phrase could never match."""
    phrases = [p for rule in get_patterns().values() if isinstance(rule, list) for p in rule]
    assert phrases
    assert [p for p in phrases if p != p.lower()] == []
