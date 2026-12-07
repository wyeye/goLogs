"""URL sanitizer: correctness on URLs, linear scan and bounded input."""

from __future__ import annotations

import time

from golog.contrib._common import MAX_SANITIZE_CHARS, sanitize_message


def test_sanitize_message_strips_url_query_fragment_and_password():
    message = (
        "GET http://user:hunter2@example.test:8080/p?token=SECRET#frag failed; "
        "retry /p?token=SECRET failed"
    )
    clean = sanitize_message(message)
    assert clean == (
        "GET http://user@example.test:8080/p failed; retry /p failed"
    )
    # Ordinary errors and non-URL slashes are untouched.
    assert sanitize_message("boom") == "boom"
    assert sanitize_message("a/b?not-a-url") == "a/b?not-a-url"


def test_sanitize_message_is_linear_on_long_word_runs():
    """A long run of word characters must not cause quadratic backtracking."""
    text = "a" * 262_144
    started = time.perf_counter()
    clean = sanitize_message(text)
    elapsed = time.perf_counter() - started
    assert elapsed < 1.0, "sanitizing a 256k word run took %.3fs" % elapsed
    assert clean == "a" * MAX_SANITIZE_CHARS


def test_sanitize_message_truncates_before_scanning():
    """Input past the bound is dropped, so a URL there cannot leak."""
    text = "x" * (MAX_SANITIZE_CHARS - 5) + " http://h/p?token=SECRET"
    clean = sanitize_message(text)
    assert "SECRET" not in clean
    assert len(clean) <= MAX_SANITIZE_CHARS
    # A URL inside the bound is still sanitized, not merely cut.
    prefix = "GET http://h/p?token=SECRET failed "
    head = prefix + "y" * MAX_SANITIZE_CHARS
    assert sanitize_message(head) == "GET http://h/p failed " + "y" * (
        MAX_SANITIZE_CHARS - len(prefix)
    )
