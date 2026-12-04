"""
Keyword-based topic detection.

Simple and explainable on purpose: count keyword hits per topic in the
cleaned text, return the topic with the most hits. No topic modeling,
no ML — that's an optional later enhancement, not v1.
"""

import re

from preprocessing import clean_text
from topics_config import TOPICS

# Pre-compile a whole-word/phrase pattern per topic so short keywords like
# "ai" don't match inside unrelated words (e.g. "campaign", "rainforest").
_TOPIC_PATTERNS = {
    topic: [re.compile(r"\b" + re.escape(kw) + r"\b") for kw in keywords]
    for topic, keywords in TOPICS.items()
}


def detect_topic(text: str) -> str:
    """Return the best-matching topic for `text`, or 'Other' if none match."""
    cleaned = clean_text(text)
    if not cleaned:
        return "Other"

    scores: dict[str, int] = {}
    for topic, patterns in _TOPIC_PATTERNS.items():
        hits = sum(1 for pattern in patterns if pattern.search(cleaned))
        if hits > 0:
            scores[topic] = hits

    if not scores:
        return "Other"

    return max(scores, key=scores.get)

