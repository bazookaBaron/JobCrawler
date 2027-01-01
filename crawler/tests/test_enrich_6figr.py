from src.pgpipe.enrich_6figr import rows_of


def test_averages_only_from_three_or_more_people():
    d = {"region": "in", "postfix": "lakhs", "searchTerm": {"company": True}, "facets": {
        "titleLevel": [{"label": "L4 (Software Engineer)", "track": "Software Engineer", "count": 10, "avgCtc": 20,
                        "medianExperience": 2, "ctc": {"p25": 15, "p50": 19, "p75": "--"}},
                       {"label": "L9", "track": "Software Engineer", "count": 1, "avgCtc": 90, "medianExperience": 12, "ctc": {}}],
        "topTitles": [{"label": "product manager", "count": 4, "avgSal": 43}, {"label": "cfo", "count": 2, "avgSal": 300}]}}
    rows = {(r[0], r[1]): r[3:] for r in rows_of(d)}
    assert rows == {("software", "0-2"): (1_500_000, 1_900_000, 2_000_000, 10), ("product", ""): (4_300_000,) * 3 + (4,)}
    assert rows_of(d | {"region": "us"}) == [] and rows_of(d | {"searchTerm": {"company": False}}) == []
