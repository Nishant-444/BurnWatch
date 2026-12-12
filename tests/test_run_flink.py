from scripts.run_flink import plan_statements


def test_plan_names_and_target_phases():
    sql = "CREATE TABLE a (x INT);\n  insert into a SELECT 1;"
    plan = plan_statements(sql, "costguard-02_resource_state")
    assert [p[0] for p in plan] == ["costguard-02-resource-state-1", "costguard-02-resource-state-2"]
    assert plan[0][1] == "CREATE TABLE a (x INT)"
    assert plan[0][2] == {"COMPLETED"}
    assert plan[1][2] == {"RUNNING"}
