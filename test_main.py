from buffer import run


def test_nothing_lost_or_duplicated():
    out = run(4, 3, 200, 2)
    assert len(out) == len(set(out)) == 800
