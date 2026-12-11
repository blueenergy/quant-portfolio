import mongomock

from portfolio.ai_risk_review import check_irm_qa_concerns


def _db(rows):
    db = mongomock.MongoClient()["quant_data"]
    db["irm_qa"].insert_many(rows)
    return db


def test_irm_qa_volume_and_keywords_produce_medium_finding():
    rows = [
        {
            "ts_code": "000066.SZ",
            "answer_date": "20261210",
            "q": f"问题{i}：是否有减持计划？",
            "a": "公司口径：以公告为准。",
            "url": f"https://example/{i}",
        }
        for i in range(12)
    ]
    findings = check_irm_qa_concerns(_db(rows), "000066.SZ", "20261211")
    assert len(findings) == 1
    assert findings[0].severity == "medium"
    assert "减持" in findings[0].detail
    assert findings[0].metrics["qa_count"] == 12


def test_irm_qa_low_volume_returns_no_finding():
    rows = [
        {
            "ts_code": "000066.SZ",
            "answer_date": "20261210",
            "q": "普通问题",
            "a": "普通回答",
            "url": "https://example/1",
        }
        for _ in range(3)
    ]
    assert check_irm_qa_concerns(_db(rows), "000066.SZ", "20261211") == []


def test_irm_qa_high_volume_without_keywords_is_low():
    rows = [
        {
            "ts_code": "000066.SZ",
            "answer_date": "20261210",
            "q": "普通问题",
            "a": "普通回答",
            "url": f"https://example/{i}",
        }
        for i in range(12)
    ]
    findings = check_irm_qa_concerns(_db(rows), "000066.SZ", "20261211")
    assert len(findings) == 1
    assert findings[0].severity == "low"
