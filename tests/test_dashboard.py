import json
import re

import duckdb
import pytest

from energy_lakehouse import dashboard


def test_render_embeds_data_without_closing_the_script(tmp_path, monkeypatch):
    monkeypatch.setattr(dashboard, "load", lambda gold: {"months": [{"month": "</script>"}]})
    page = dashboard.render(tmp_path, tmp_path / "site" / "index.html").read_text("utf-8")
    assert page.count("</script>") == 1
    payload = re.search(r"const DATA = (.*);\n", page)[1]
    assert json.loads(payload) == {"months": [{"month": "</script>"}]}


def test_missing_gold_fails_loudly(tmp_path):
    with pytest.raises(duckdb.IOException):
        dashboard.render(tmp_path, tmp_path / "index.html")
