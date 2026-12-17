from consumer.transform import hash_email, mask_event, mask_name, validate

SALT = "test-salt"


def good_event():
    return {
        "event_id": "6f1c2a3e-1b2c-4d5e-8f90-123456789abc",
        "member_id": 42,
        "name": "Jane Smith",
        "email": "Jane.Smith@Example.com",
        "city": "Seattle",
        "country": "US",
        "event_type": "login",
        "event_time": "2026-12-16T12:00:00+00:00",
    }


def test_valid_event_has_no_errors():
    assert validate(good_event()) == []


def test_missing_email_is_rejected():
    event = good_event()
    del event["email"]
    assert "missing email" in validate(event)


def test_unknown_event_type_is_rejected():
    event = good_event()
    event["event_type"] = "hack"
    assert validate(event) != []


def test_bad_timestamp_is_rejected():
    event = good_event()
    event["event_time"] = "yesterday"
    assert validate(event) != []


def test_same_email_gives_same_hash():
    assert hash_email("jane@example.com", SALT) == hash_email(" JANE@example.com ", SALT)


def test_different_salt_gives_different_hash():
    assert hash_email("jane@example.com", "a") != hash_email("jane@example.com", "b")


def test_mask_name_keeps_only_initials():
    assert mask_name("Jane Smith") == "J. S."


def test_masked_event_contains_no_raw_pii():
    masked = mask_event(good_event(), SALT)
    assert "email" not in masked
    assert "name" not in masked
    assert "Jane" not in str(masked)
    assert masked["email_domain"] == "example.com"
    assert len(masked["email_hash"]) == 64