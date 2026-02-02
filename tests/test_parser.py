import re
from bot.parser import parse_schedule


def test_parse_0402_basic():
    res = parse_schedule('/workspaces/brpct/04.02.xlsx')
    assert 'courses' in res
    assert isinstance(res['courses'], list)
    assert len(res['courses']) >= 1

    # try find 1 курс
    c = None
    for course in res['courses']:
        if '1 курс' in course['label']:
            c = course
            break
    if c is None:
        c = res['courses'][0]

    assert isinstance(c.get('groups'), dict)
    assert len(c.get('groups', {})) >= 1
    assert isinstance(c.get('bells'), list)
    assert len(c.get('bells')) >= 1

    time_re = re.compile(r"\d{1,2}[:\.]\d{2}\s*-\s*\d{1,2}[:\.]\d{2}")
    for b in c['bells']:
        assert isinstance(b.get('pair'), int)
        assert isinstance(b.get('times'), list)
        assert all(time_re.search(t) for t in b.get('times'))
