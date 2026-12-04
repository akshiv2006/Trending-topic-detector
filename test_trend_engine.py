"""
Standalone test for the trend engine — no Kafka needed.

Feeds synthetic, precisely-timed events into TrendEngine and checks the
math by hand, so Phase 4 can be verified independently before wiring it
into the live consumer.

Run:
    python test_trend_engine.py
"""

from datetime import datetime, timedelta, timezone

from trend_engine import TrendEngine


def approx(a: float, b: float, tol: float = 0.01) -> bool:
    return abs(a - b) < tol


def run() -> None:
    engine = TrendEngine(window_minutes=10)
    now = datetime(2026, 9, 21, 12, 0, 0, tzinfo=timezone.utc)

    # Previous window (10-20 min ago): AI = 20 mentions
    prev_time = now - timedelta(minutes=15)
    for _ in range(20):
        engine.add_event("Artificial Intelligence", prev_time)

    # Current window (0-10 min ago): AI = 40, Sports = 30 (Sports is brand new)
    cur_time = now - timedelta(minutes=5)
    for _ in range(40):
        engine.add_event("Artificial Intelligence", cur_time)
    for _ in range(30):
        engine.add_event("Sports", cur_time)

    trends = {t.topic: t for t in engine.compute_trends(now)}

    print("Computed trends:")
    for t in trends.values():
        print(f"  {t.topic:24s} count={t.count:3d} pct={t.percentage:6.2f}% "
              f"growth={t.growth:7.2f}% score={t.trend_score:6.2f} status={t.status}")

    ai, sports = trends["Artificial Intelligence"], trends["Sports"]

    checks = [
        ("AI current count == 40", ai.count == 40),
        ("AI percentage == 40/70*100", approx(ai.percentage, 40 / 70 * 100)),
        ("AI growth == (40-20)/20*100 = 100%", approx(ai.growth, 100.0)),
        ("AI trend_score == 0.6*100 + 0.4*57.14", approx(ai.trend_score, 0.6 * 100 + 0.4 * (40 / 70 * 100))),
        ("AI status == Highly Trending", "Highly Trending" in ai.status),
        ("Sports count == 30", sports.count == 30),
        ("Sports growth == 100% (new topic, prev=0)", approx(sports.growth, 100.0)),
        ("Sports percentage == 30/70*100", approx(sports.percentage, 30 / 70 * 100)),
    ]

    print("\nChecks:")
    all_passed = True
    for label, passed in checks:
        print(f"  [{'PASS' if passed else 'FAIL'}] {label}")
        all_passed = all_passed and passed

    emerging = engine.emerging_topics(now, threshold=50)
    emerging_topics = {t.topic for t in emerging}
    emerging_ok = emerging_topics == {"Artificial Intelligence", "Sports"}
    print(f"  [{'PASS' if emerging_ok else 'FAIL'}] Emerging topics (threshold=50%) == "
          f"{{AI, Sports}}, got {emerging_topics}")
    all_passed = all_passed and emerging_ok

    print("\nRESULT:", "ALL CHECKS PASSED" if all_passed else "SOME CHECKS FAILED")


if __name__ == "__main__":
    run()
