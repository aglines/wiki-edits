"""Message checks, row validation and dead-letter records."""
import pytest

from wiki_pipeline.schema import (
    BQ_SCHEMA,
    DLQ_SCHEMA,
    SCHEMA_FIELDS,
    SCHEMA_VERSION,
    SchemaValidator,
    validate_message_structure,
)

META = {'id': '1', 'dt': '2023-01-01T12:00:00Z', 'domain': 'en.wikipedia.org'}
ROW = {'evt_id': '1', 'type': 'edit', 'domain': 'en.wikipedia.org'}


def columns(schema: str) -> dict:
    """Parse 'name:TYPE,' lines."""
    return dict(line.rstrip(',').split(':') for line in schema.split())


@pytest.mark.parametrize('event_type', ['edit', 'new', 'log', 'categorize', 'move'])
def test_known_event_types_accepted(event_type):
    assert validate_message_structure({'meta': META, 'type': event_type}) is True


@pytest.mark.parametrize('message', [
    {'type': 'edit'},
    {'meta': 'text', 'type': 'edit'},
    {'meta': {k: v for k, v in META.items() if k != 'id'}, 'type': 'edit'},
    {'meta': META},
    {'meta': META, 'type': 'unknown'},
])
def test_malformed_messages_rejected(message):
    assert validate_message_structure(message) is False


@pytest.mark.parametrize('extra', [
    {},                       # optional columns may be absent
    {'title': None},          # or null
    {'new_upstream_field': 1},  # and unknown fields are tolerated
])
def test_row_with_required_fields_is_valid(extra):
    assert SchemaValidator().validate_record({**ROW, **extra}) == (True, [])


@pytest.mark.parametrize('field, value', [
    ('title', 123), ('ns', 'text'), ('bot', 'yes'), ('dt_server', 1.5), ('evt_id', None),
])
def test_wrong_type_reported_for_field(field, value):
    is_valid, [error] = SchemaValidator().validate_record({**ROW, field: value})
    assert not is_valid
    assert (error.category, error.field) == ('TYPE_MISMATCH', field)


def test_dead_letter_record_is_debuggable_and_fits_its_table():
    validator = SchemaValidator()
    bad = {'type': 'edit', 'domain': 'en.wikipedia.org', 'ns': 'text'}
    _, errors = validator.validate_record(bad)
    record = validator.create_dlq_record(bad, errors)

    assert set(record) == set(columns(DLQ_SCHEMA))
    assert record['_error_category'] == 'MISSING_REQUIRED_FIELD'  # outranks the type error
    assert 'evt_id' in record['_error_details'] and 'ns' in record['_error_details']
    assert record['_original_payload'] == str(bad)
    assert record['_schema_version'] == SCHEMA_VERSION


def test_validator_and_bigquery_schemas_agree():
    """The columns are written out twice; a mismatch would fail at insert time."""
    assert {name: f['type'] for name, f in SCHEMA_FIELDS.items()} == columns(BQ_SCHEMA)
