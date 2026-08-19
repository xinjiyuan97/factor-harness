from __future__ import annotations

from typing import Any

from factor_harness import (
    content_hash,
    information_store_hash,
    materialize_information_feature,
    query_information_events,
    summarize_information_events,
)


def _event(
    event_id: str,
    *,
    domain: str = "news",
    available_at: str = "2026-08-15T01:00:01Z",
    category: str = "earnings",
    content: str = "v1",
    cluster: str = "cluster-1",
) -> dict[str, Any]:
    return {
        "domain": domain,
        "event_id": event_id,
        "revision_seq": 1,
        "source_id": "exchange",
        "source_record_id": f"source-{event_id}",
        "published_at": "2026-08-15T01:00:00Z",
        "received_at": available_at,
        "available_at": available_at,
        "effective_from": None,
        "effective_to": None,
        "status": "published",
        "category": category,
        "language": "zh",
        "jurisdiction": "CN",
        "authority": "PBOC" if domain == "policy" else None,
        "headline": "test",
        "content_hash": content_hash({"content": content}),
        "dedup_cluster_id": cluster,
        "quality_flags": 0,
    }


def _link(event_id: str, *, domain: str = "news") -> dict[str, Any]:
    return {
        "domain": domain,
        "event_id": event_id,
        "event_revision_seq": 1,
        "instrument_id": 600000,
        "entity_ref": "instrument:600000",
        "relation": "subject",
        "confidence_ppm": 990000,
        "available_at": "2026-08-15T01:00:02Z",
        "linker_ref": "entity-linker@1",
        "linker_hash": content_hash({"model": "linker"}),
    }


def _query() -> dict[str, Any]:
    return {
        "decision_time": "2026-08-15T01:30:00Z",
        "published_start": None,
        "published_end": None,
        "domains": [],
        "categories": [],
        "source_ids": [],
        "instrument_ids": [600000],
        "entity_refs": [],
        "include_retracted": False,
        "limit": 100,
    }


def test_query_and_summary_cover_news_and_policy() -> None:
    events = [
        _event("n1"),
        _event("p1", domain="policy", category="monetary_policy", cluster="cluster-2"),
    ]
    links = [_link("n1"), _link("p1", domain="policy")]

    visible = query_information_events(events, links, [], _query())
    summary = summarize_information_events(events, links, [], _query())

    assert {item["event"]["domain"] for item in visible} == {"news", "policy"}
    assert summary["visible_event_count"] == 2
    assert summary["by_domain"] == {"news": 1, "policy": 1}
    assert information_store_hash(events, links, []).startswith("blake3:")


def test_materialization_deduplicates_and_binds_extractor() -> None:
    events = [
        _event("n1", content="v1"),
        _event(
            "n2",
            available_at="2026-08-15T01:00:02Z",
            content="v2",
        ),
    ]
    links = [_link("n1"), _link("n2")]
    extractor_hash = content_hash({"model": "sentiment"})
    signals = [
        {
            "domain": "news",
            "event_id": event["event_id"],
            "event_revision_seq": 1,
            "signal_ref": "sentiment@1",
            "value_f64": value,
            "available_at": "2026-08-15T01:00:03Z",
            "extractor_ref": "sentiment-model@1",
            "extractor_hash": extractor_hash,
            "input_content_hash": event["content_hash"],
            "quality_flags": 0,
        }
        for event, value in zip(events, [0.7, 0.8], strict=True)
    ]
    plan = {
        "resource_ref": "event-feature:sentiment-1h@v1",
        "signal_ref": "sentiment@1",
        "extractor_hash": extractor_hash,
        "domains": ["news"],
        "categories": ["earnings"],
        "policy_timing": "announced",
        "aggregation": "sum",
        "lookback_ns": 3_600_000_000_000,
        "half_life_ns": None,
        "minimum_events": 1,
        "deduplicate": True,
    }
    result = materialize_information_feature(
        events,
        links,
        signals,
        plan,
        [
            {
                "instrument_id": 600000,
                "observation_time": "2026-08-15T01:30:00Z",
                "decision_time": "2026-08-15T01:30:00Z",
            }
        ],
    )

    assert result[0]["event_count"] == 1
    assert result[0]["value_f64"] == 0.7
    assert result[0]["feature_plan_hash"].startswith("blake3:")
