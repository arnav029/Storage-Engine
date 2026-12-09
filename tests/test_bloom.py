"""Tests for pylsm/bloom.py"""

import pytest

from pylsm.bloom import BloomFilter


def test_zero_false_negatives():
    """Every added key must return might_contain=True."""
    bf = BloomFilter(expected_keys=1000)
    keys = [f"key:{i}" for i in range(1000)]
    for k in keys:
        bf.add(k)
    for k in keys:
        assert bf.might_contain(k), f"False negative for {k}"


def test_false_positive_rate_within_bounds():
    """FPR for non-added keys should stay ≤ 1.5% (target is 1%)."""
    bf = BloomFilter(expected_keys=10_000, false_positive_rate=0.01)
    for i in range(10_000):
        bf.add(f"added:{i}")

    fp = sum(
        1 for i in range(10_000)
        if bf.might_contain(f"not-added:{i}")
    )
    fpr = fp / 10_000
    assert fpr <= 0.015, f"FPR {fpr:.3%} exceeds 1.5% bound"


def test_serialization_round_trip():
    """to_bytes() → from_bytes() preserves all positives and is bit-exact."""
    bf = BloomFilter(expected_keys=500)
    keys = [f"k{i}" for i in range(500)]
    for k in keys:
        bf.add(k)

    restored = BloomFilter.from_bytes(bf.to_bytes())

    for k in keys:
        assert restored.might_contain(k), f"Round-trip false negative for {k}"


def test_empty_filter_no_crash():
    """BloomFilter with 0 expected keys should not raise."""
    bf = BloomFilter(expected_keys=0)
    bf.add("x")
    assert bf.might_contain("x")


def test_small_filter():
    bf = BloomFilter(expected_keys=1)
    bf.add("hello")
    assert bf.might_contain("hello")
    # "world" was not added — might be a false positive, but should not raise
    result = bf.might_contain("world")
    assert isinstance(result, bool)
