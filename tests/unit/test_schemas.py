"""S1 spec."""

import pytest

pytestmark = pytest.mark.skip(reason="S1: implement schemas.PaymentEvent first")


def test_float_amount_rejected(): ...  # 12.5 must NOT be coerced
def test_string_amount_rejected(): ...  # "1250" must NOT be coerced
def test_unknown_field_rejected(): ...  # extra="forbid"
def test_naive_datetime_rejected(): ...
def test_bad_currency_rejected(): ...
def test_refund_sign_rule_enforced(): ...
def test_oversized_event_id_rejected(): ...
