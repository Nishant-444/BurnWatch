from costguard.sqlfiles import split_sql


def test_split_ignores_semicolons_in_strings_and_comments():
    text = "-- a; comment\nCREATE TABLE a (x STRING);\nINSERT INTO a SELECT 'x;y';\n\n"
    assert split_sql(text) == ["CREATE TABLE a (x STRING)", "INSERT INTO a SELECT 'x;y'"]


def test_split_keeps_last_statement_without_semicolon():
    assert split_sql("SELECT 1;\nSELECT 2\n") == ["SELECT 1", "SELECT 2"]


def test_split_handles_escaped_quote_in_string():
    assert split_sql("SELECT 'it''s; fine';") == ["SELECT 'it''s; fine'"]
