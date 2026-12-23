"""How SQL Server returns the seventh digit of its fractional seconds."""

from debussy.provider.database.mssql.dialect import exact_times

DESCRIBED = [
    ("id", "int", None, 0),
    ("na]me", "varchar(20)", "Latin1_General_CI_AS", 0),
    ("created_at", "datetime2(7)", None, 7),
    ("updated_at", "datetimeoffset(7)", None, 7),
    ("rounded_at", "datetime2(3)", None, 3),
]


def test_the_declared_columns_are_read_as_text(caplog):
    asked = []

    def execute(sql):
        asked.append(sql)
        return DESCRIBED

    query = "SELECT * FROM t WHERE a = 'x'"
    sql = exact_times(execute, query, {"created_at", "updated_at", "other"})
    assert (
        "dm_exec_describe_first_result_set(N'SELECT * FROM t WHERE a = ''x'''"
        in (asked[0])
    )
    assert sql == (
        "EXECUTE sp_executesql N'SELECT * FROM t WHERE a = ''x''' WITH RESULT SETS (("
        "[id] int NULL, "
        "[na]]me] varchar(20) COLLATE Latin1_General_CI_AS NULL, "
        "[created_at] VARCHAR(40) NULL, "
        "[updated_at] VARCHAR(40) NULL, "
        "[rounded_at] datetime2(3) NULL))"
    )
    assert not caplog.records


def test_the_other_columns_lose_the_digit_with_a_warning(caplog):
    assert exact_times(lambda sql: DESCRIBED, "SELECT 1", set()) == "SELECT 1"
    assert "in created_at, updated_at, and the last one is lost" in caplog.text


def test_a_query_without_such_columns_does_not_change(caplog):
    assert exact_times(lambda sql: DESCRIBED[:2], "SELECT 1", {"id"}) == "SELECT 1"
    assert not caplog.records


def test_a_query_that_cannot_be_described_runs_as_it_is(caplog):
    def fail(sql):
        raise RuntimeError("no permission on secret-host")

    assert exact_times(fail, "SELECT 1", {"c"}) == "SELECT 1"
    assert "RuntimeError" in caplog.text
    assert "secret-host" not in caplog.text
    unnamed = [(None, "datetime2(7)", None, 7)]
    assert exact_times(lambda sql: unnamed, "SELECT 1", {"c"}) == "SELECT 1"
    assert "cannot return c as text" in caplog.text
