"""
Text preprocessing for streaming events.

clean_text() is the single reusable entry point every other module
should call before doing keyword matching or analysis.
"""

import re

_URL_PATTERN = re.compile(r"https?://\S+|www\.\S+")
_PUNCTUATION_PATTERN = re.compile(r"[^\w\s]")
_WHITESPACE_PATTERN = re.compile(r"\s+")


def clean_text(text: str) -> str:
    """Lowercase, strip URLs/punctuation, collapse whitespace.

    Kept intentionally simple so keyword matching in topic_detector.py
    stays reliable (e.g. "artificial intelligence" survives intact).
    """
    if not text:
        return ""

    text = text.lower()
    text = _URL_PATTERN.sub("", text)
    text = _PUNCTUATION_PATTERN.sub(" ", text)
    text = _WHITESPACE_PATTERN.sub(" ", text).strip()
    return text


def tokenize(text: str) -> list[str]:
    """Split cleaned text into words. Used where word-level ops are needed."""
    return clean_text(text).split()
