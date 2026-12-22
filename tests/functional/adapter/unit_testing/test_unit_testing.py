import pytest
from dbt.tests.adapter.unit_testing.test_case_insensitivity import (
    BaseUnitTestCaseInsensivity,
)
from dbt.tests.adapter.unit_testing.test_invalid_input import BaseUnitTestInvalidInput
from dbt.tests.adapter.unit_testing.test_types import (
    BaseUnitTestingTypes,
    BaseUnitTestingVarcharFixtureNoTruncation,
)
from dbt.tests.util import relation_from_name, run_dbt


@pytest.mark.skip_profile("starburst_galaxy")
class TestTrinoUnitTestingTypesTrinoStarburst(BaseUnitTestingTypes):
    @pytest.fixture
    def data_types(self):
        # sql_value, yaml_value
        return [
            ["1", "1"],
            ["'1'", "1"],
            ["true", "true"],
            ["DATE '2020-01-02'", "2020-01-02"],
            ["TIMESTAMP '2013-11-03 00:00:00'", "2013-11-03 00:00:00"],
            ["TIMESTAMP '2013-11-03 00:00:00-0'", "2013-11-03 00:00:00-0"],
            ["DECIMAL '1'", "1"],
            [
                """JSON '{"bar": "baz", "balance": 7.77, "active": false}'""",
                """'{"bar": "baz", "balance": 7.77, "active": false}'""",
            ],
        ]


# JSON type is not supported on object storage connectors
@pytest.mark.skip_profile("trino_starburst")
class TestTrinoUnitTestingTypesGalaxy(BaseUnitTestingTypes):
    @pytest.fixture
    def data_types(self):
        # sql_value, yaml_value
        return [
            ["1", "1"],
            ["'1'", "1"],
            ["true", "true"],
            ["DATE '2020-01-02'", "2020-01-02"],
            ["TIMESTAMP '2013-11-03 00:00:00'", "2013-11-03 00:00:00"],
            ["TIMESTAMP '2013-11-03 00:00:00-0'", "2013-11-03 00:00:00-0"],
            ["DECIMAL '1'", "1"],
        ]


class TestTrinoUnitTestCaseInsensitivity(BaseUnitTestCaseInsensivity):
    pass


class TestTrinoUnitTestInvalidInput(BaseUnitTestInvalidInput):
    pass


class TestTrinoUnitTestingVarcharFixtureNoTruncation(BaseUnitTestingVarcharFixtureNoTruncation):
    pass


my_upstream_model_sql = """
select 1 as id
"""

my_model_sql = """
select id from {{ ref('my_upstream_model') }}
"""

unit_tests_yml = """
unit_tests:
  - name: test_my_model
    model: my_model
    given:
      - input: ref('my_upstream_model')
        rows:
          - {id: 1}
    expect:
      rows:
        - {id: 1}
"""


class TestTrinoUnitTestLeftoverTempTable:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "my_upstream_model.sql": my_upstream_model_sql,
            "my_model.sql": my_model_sql,
            "unit_tests.yml": unit_tests_yml,
        }

    def test_leftover_temp_table(self, project):
        run_dbt(["run"])

        # A run that fails between creating and dropping its temp table leaves it behind
        temp_relation = relation_from_name(project.adapter, "test_my_model__dbt_tmp")
        project.run_sql(f"create table {temp_relation} as select 1 as id")

        results = run_dbt(["test", "--select", "test_type:unit"])
        assert len(results) == 1

        tables = project.run_sql(
            f"""
            select table_name from {temp_relation.database}.information_schema.tables
            where table_schema = '{temp_relation.schema}'
            and table_name = '{temp_relation.identifier}'
            """,
            fetch="all",
        )
        assert len(tables) == 0
