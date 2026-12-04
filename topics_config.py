"""
Topic definitions for keyword-based topic detection.

Each topic maps to a list of keywords/phrases. If any of them appears
in an event's cleaned text, that's a match for the topic. Keep this
list editable without touching detection logic.
"""

TOPICS: dict[str, list[str]] = {
    "Artificial Intelligence": [
        "ai", "artificial intelligence", "machine learning", "deep learning",
        "llm", "chatbot", "generative ai", "ai agent", "neural network",
        "gpt", "algorithm",
    ],
    "Sports": [
        "cricket", "football", "tennis", "match", "player", "team",
        "tournament", "championship", "olympic", "coach", "league",
    ],
    "Technology": [
        "smartphone", "laptop", "software", "app", "chip", "processor",
        "gadget", "device", "cybersecurity", "cloud computing", "robotics",
    ],
    "Business": [
        "company", "startup", "stock market", "profit", "revenue",
        "merger", "funding", "earnings", "economy", "inflation",
        "interest rates",
    ],
    "Science": [
        "scientists", "research", "study", "vaccine", "climate",
        "genome", "space", "exoplanet", "renewable energy",
        "carbon capture",
    ],
    "Entertainment": [
        "movie", "singer", "streaming", "actor", "music festival",
        "album", "director", "box office", "award show", "celebrity",
    ],
    "Automobile": [
        "car", "electric vehicle", "ev", "automaker", "hybrid vehicle",
        "self-driving", "vehicle", "charging network",
    ],
    "Politics": [
        "government", "lawmakers", "election", "president", "policy",
        "bill", "legislation", "diplomatic", "trade agreement", "budget",
    ],
}
