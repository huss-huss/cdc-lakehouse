import random
from collections import Counter

from cdc_lakehouse.generator import Action, choose_action, next_status, random_amount


def test_order_lifecycle() -> None:
    assert next_status("pending") == "paid"
    assert next_status("paid") == "shipped"
    assert next_status("shipped") == "delivered"
    assert next_status("delivered") is None
    assert next_status("cancelled") is None


def test_first_action_is_new_customer() -> None:
    assert choose_action(random.Random(1), has_customers=False) is Action.NEW_CUSTOMER


def test_action_mix_contains_every_kind() -> None:
    rng = random.Random(42)
    seen = Counter(choose_action(rng, has_customers=True) for _ in range(2000))
    assert set(seen) == set(Action)
    assert seen[Action.NEW_ORDER] > seen[Action.DELETE_ORDER]


def test_amount_in_range_and_two_decimals() -> None:
    rng = random.Random(7)
    for _ in range(100):
        a = random_amount(rng)
        assert 5 <= a <= 500
        assert a.as_tuple().exponent == -2
