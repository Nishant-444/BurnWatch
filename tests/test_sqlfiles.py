from costguard.sqlfiles import split_sql


def test_split_ignores_semicolons_in_strings_and_comments():
    text = "-- a; comment\nCREATE TABLE a (x STRING);\nINSERT INTO a SELECT 'x;y';\n\n"
    assert split_sql(text) == ["CREATE TABLE a (x STRING)", "INSERT INTO a SELECT 'x;y'"]


def test_split_keeps_last_statement_without_semicolon():
    assert split_sql("SELECT 1;\nSELECT 2\n") == ["SELECT 1", "SELECT 2"]


def test_split_handles_escaped_quote_in_string():
    assert split_sql("SELECT 'it''s; fine';") == ["SELECT 'it''s; fine'"]


def test_render_substitutes_placeholders_and_escapes_quotes():
    from costguard.sqlfiles import render_sql
    text = "WITH ('username' = '${LIGHTNING_API_KEY}', 'password' = '${LIGHTNING_API_SECRET}')"
    out = render_sql(text, {"LIGHTNING_API_KEY": "K1", "LIGHTNING_API_SECRET": "a'b"})
    assert out == "WITH ('username' = 'K1', 'password' = 'a''b')"


def test_render_unknown_placeholder_raises():
    import pytest
    from costguard.sqlfiles import render_sql
    with pytest.raises(KeyError, match="NOPE"):
        render_sql("SELECT '${NOPE}'", {})


def test_render_leaves_text_without_placeholders_untouched():
    from costguard.sqlfiles import render_sql
    assert render_sql("SELECT '$x', '{y}'", {}) == "SELECT '$x', '{y}'"
