from matrix import layout_is_post_write


def test_layout_within_fifteen_minutes_is_post_write(tmp_path):
    layout = tmp_path / "layout.json"
    layout.write_text('{"dumped_at": "2026-12-31T01:40:00+00:00"}', encoding="utf-8")
    assert layout_is_post_write(str(layout), "2026-12-31T01:33:48+00:00")


def test_layout_hours_later_is_not_post_write(tmp_path):
    layout = tmp_path / "layout.json"
    layout.write_text('{"dumped_at": "2026-12-31T07:44:42+00:00"}', encoding="utf-8")
    assert not layout_is_post_write(str(layout), "2026-12-31T01:33:48+00:00")
