from scripts.run_flink import plan_statements


def test_plan_names_and_target_phases():
    sql = "CREATE TABLE a (x INT);\n  insert into a SELECT 1;"
    plan = plan_statements(sql, "costguard-02_resource_state")
    assert [p[0] for p in plan] == ["costguard-02-resource-state-1", "costguard-02-resource-state-2"]
    assert plan[0][1] == "CREATE TABLE a (x INT)"
    assert plan[0][2] == {"COMPLETED"}
    assert plan[1][2] == {"RUNNING"}


def test_placeholder_values_come_from_settings_upper_cased():
    from costguard.config import Settings
    from scripts.run_flink import placeholder_values
    from tests.conftest import REQUIRED
    vals = placeholder_values(Settings(_env_file=None, **REQUIRED))
    assert vals["LIGHTNING_API_KEY"] == "k"
    assert vals["CONFLUENT_ORG_ID"] == "org-test"
    assert vals["ENV_ID"] == "env-0mxq86"
