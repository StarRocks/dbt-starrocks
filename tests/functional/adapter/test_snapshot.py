"""Snapshot lifecycle on StarRocks: updates, hard deletes and revives, in default_catalog and
in an Iceberg catalog.

Each run points the snapshot at a different seed (`--vars "seed_name: ..."`), so the source
changes without UPDATE or DELETE statements, which StarRocks restricts by table type.
"""

import pytest
from dbt.tests.util import relation_from_name, run_dbt

# v1 -> v2: 1 unchanged, 2 updated, 3 hard-deleted, 4 new.
# v2 -> v3: 3 revived with a new updated_at.
seed_v1_csv = """
id,part,name,updated_at
1,x,a,2024-01-01 00:00:00
2,x,b,2024-01-01 00:00:00
3,x,c,2024-01-01 00:00:00
""".lstrip()

seed_v2_csv = """
id,part,name,updated_at
1,x,a,2024-01-01 00:00:00
2,x,b2,2024-01-02 00:00:00
4,x,d,2024-01-02 00:00:00
""".lstrip()

seed_v3_csv = """
id,part,name,updated_at
1,x,a,2024-01-01 00:00:00
2,x,b2,2024-01-02 00:00:00
3,x,c,2024-01-03 00:00:00
4,x,d,2024-01-02 00:00:00
""".lstrip()

snapshot_sql = """
{{% snapshot snap %}}
{{{{ config(
    alias='{alias}',
    unique_key={unique_key},
    {strategy},
    hard_deletes='{hard_deletes}',
    {extra_config}
) }}}}
select * from {{{{ ref(var('seed_name', 'v1')) }}}}
{{% endsnapshot %}}
"""

EXTERNAL_CATALOG = "iceberg_catalog"
EXTERNAL_DATABASE = "dbt_snapshot_db"

CUSTOM_COLUMN_NAMES = {
    "dbt_scd_id": "scd_id",
    "dbt_updated_at": "updated",
    "dbt_valid_from": "valid_from",
    "dbt_valid_to": "valid_to",
    "dbt_is_deleted": "is_deleted",
}


class BaseSnapshotLifecycle:
    alias = "snap"
    unique_key = "'id'"
    strategy = "strategy='timestamp', updated_at='updated_at'"
    hard_deletes = "invalidate"
    extra_config = ""
    valid_to = "dbt_valid_to"
    valid_to_current = None

    # (id, is_current) after each run.
    expected_v1 = [(1, 1), (2, 1), (3, 1)]
    # 2's first version and the deleted 3 are closed; 2's new version and 4 are current.
    expected_v2 = [(1, 1), (2, 0), (2, 1), (3, 0), (4, 1)]
    expected_v3 = [(1, 1), (2, 0), (2, 1), (3, 0), (3, 1), (4, 1)]

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"v1.csv": seed_v1_csv, "v2.csv": seed_v2_csv, "v3.csv": seed_v3_csv}

    @pytest.fixture(scope="class")
    def snapshots(self):
        valid_to_current = (
            f'dbt_valid_to_current="{self.valid_to_current}",' if self.valid_to_current else ""
        )
        return {
            "snap.sql": snapshot_sql.format(
                alias=self.alias,
                unique_key=self.unique_key,
                strategy=self.strategy,
                hard_deletes=self.hard_deletes,
                extra_config=self.extra_config + valid_to_current,
            )
        }

    @pytest.fixture(autouse=True)
    def drop_snapshot(self, project):
        project.run_sql(f"drop table if exists {self.snapshot_relation(project)}")

    @property
    def is_current(self):
        if self.valid_to_current:
            return f"{self.valid_to} = {self.valid_to_current}"
        return f"{self.valid_to} is null"

    def snapshot_relation(self, project):
        return relation_from_name(project.adapter, self.alias)

    def table_names(self, project):
        relation = self.snapshot_relation(project)
        return {
            row[0]
            for row in project.run_sql(
                "select table_name from information_schema.tables"
                f" where table_schema = '{relation.schema}'",
                fetch="all",
            )
        }

    def rows(self, project, select=None):
        select = select or f"id, {self.is_current} as is_current"
        relation = self.snapshot_relation(project)
        return sorted(project.run_sql(f"select {select} from {relation}", fetch="all"))

    def snapshot(self, project, seed_name):
        results = run_dbt(["snapshot", "--vars", f"seed_name: {seed_name}"])
        assert [r.status for r in results] == ["success"]
        assert f"{self.alias}__dbt_tmp" not in self.table_names(project)

    def test_snapshot_lifecycle(self, project):
        run_dbt(["seed"])

        self.snapshot(project, "v1")
        assert self.rows(project) == self.expected_v1

        self.snapshot(project, "v2")
        assert self.rows(project) == self.expected_v2

        # A run with no source changes changes nothing.
        self.snapshot(project, "v2")
        assert self.rows(project) == self.expected_v2

        self.snapshot(project, "v3")
        assert self.rows(project) == self.expected_v3

        names = sorted(
            project.run_sql(
                f"select id, name from {self.snapshot_relation(project)} where {self.is_current}",
                fetch="all",
            )
        )
        assert names == [(1, "a"), (2, "b2"), (3, "c"), (4, "d")]


class BaseSnapshotHardDeletesIgnore(BaseSnapshotLifecycle):
    hard_deletes = "ignore"
    # The deleted 3 stays current until it comes back with a new updated_at.
    expected_v2 = [(1, 1), (2, 0), (2, 1), (3, 1), (4, 1)]
    expected_v3 = [(1, 1), (2, 0), (2, 1), (3, 0), (3, 1), (4, 1)]


class BaseSnapshotCheckStrategy(BaseSnapshotLifecycle):
    strategy = "strategy='check', check_cols=['name']"


class BaseSnapshotMultiUniqueKey(BaseSnapshotLifecycle):
    unique_key = "['id', 'part']"


class BaseSnapshotCustomColumnNames(BaseSnapshotLifecycle):
    extra_config = f"snapshot_meta_column_names={CUSTOM_COLUMN_NAMES},"
    valid_to = "valid_to"


class BaseSnapshotDbtValidToCurrent(BaseSnapshotLifecycle):
    valid_to_current = "cast('9999-12-31' as datetime)"

    def test_no_null_valid_to(self, project):
        run_dbt(["seed"])
        self.snapshot(project, "v1")
        self.snapshot(project, "v2")
        nulls = project.run_sql(
            f"select count(*) from {self.snapshot_relation(project)} where dbt_valid_to is null",
            fetch="one",
        )
        assert nulls[0] == 0


class BaseSnapshotNotNullSource(BaseSnapshotLifecycle):
    """A PRIMARY KEY seed makes id NOT NULL, while a hard delete's staging row has no source
    values."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"seeds": {"+table_type": "PRIMARY", "+keys": ["id"]}}


class BaseSnapshotNewRecordMode(BaseSnapshotLifecycle):
    hard_deletes = "new_record"

    def test_snapshot_lifecycle(self, project):
        run_dbt(["seed"])

        self.snapshot(project, "v1")
        self.snapshot(project, "v2")
        # The deleted 3 is closed, and a current row records the delete.
        rows = self.rows(project, "id, dbt_valid_to is null, dbt_is_deleted")
        assert rows == [
            (1, 1, "False"),
            (2, 0, "False"),
            (2, 1, "False"),
            (3, 0, "False"),
            (3, 1, "True"),
            (4, 1, "False"),
        ]


def primary_key(project, relation):
    return project.run_sql(
        "select TABLE_MODEL, PRIMARY_KEY from information_schema.tables_config"
        f" where TABLE_SCHEMA = '{relation.schema}' and TABLE_NAME = '{relation.identifier}'",
        fetch="one",
    )


class TestSnapshotLifecycle(BaseSnapshotLifecycle):
    def test_snapshot_is_primary_key_table(self, project):
        run_dbt(["seed"])
        self.snapshot(project, "v1")
        assert primary_key(project, self.snapshot_relation(project)) == (
            "PRIMARY_KEYS",
            "`dbt_scd_id`",
        )

    def test_duplicate_key_snapshot_is_refused(self, project):
        """A snapshot built by an earlier dbt-starrocks is a DUPLICATE KEY table, where the
        merge's INSERT would append rather than replace."""
        run_dbt(["seed"])
        self.snapshot(project, "v1")
        relation = self.snapshot_relation(project)
        project.run_sql(f"create table {relation.schema}.snap_dup as select * from {relation}")
        project.run_sql(f"drop table {relation}")
        project.run_sql(f"alter table {relation.schema}.snap_dup rename snap")

        results = run_dbt(["snapshot", "--vars", "seed_name: v2"], expect_pass=False)
        assert "earlier versions of dbt-starrocks" in results[0].message
        assert self.rows(project) == self.expected_v1


class TestSnapshotHardDeletesIgnore(BaseSnapshotHardDeletesIgnore):
    pass


class TestSnapshotCheckStrategy(BaseSnapshotCheckStrategy):
    pass


class TestSnapshotMultiUniqueKey(BaseSnapshotMultiUniqueKey):
    pass


class TestSnapshotCustomColumnNames(BaseSnapshotCustomColumnNames):
    def test_snapshot_is_keyed_on_custom_scd_id(self, project):
        run_dbt(["seed"])
        self.snapshot(project, "v1")
        assert primary_key(project, self.snapshot_relation(project)) == (
            "PRIMARY_KEYS",
            "`scd_id`",
        )


class TestSnapshotDbtValidToCurrent(BaseSnapshotDbtValidToCurrent):
    pass


class TestSnapshotNotNullSource(BaseSnapshotNotNullSource):
    pass


class TestSnapshotNewRecordMode(BaseSnapshotNewRecordMode):
    pass


class TestSnapshotOlapConfigRefused:
    refused = {"table_type": "table_type='DUPLICATE'", "distributed_by": "distributed_by=['id']"}

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"v1.csv": seed_v1_csv}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {
            f"snap_{key}.sql": snapshot_sql.replace("snapshot snap ", f"snapshot snap_{key} ").format(
                alias=f"snap_{key}",
                unique_key="'id'",
                strategy="strategy='timestamp', updated_at='updated_at'",
                hard_deletes="ignore",
                extra_config=config + ",",
            )
            for key, config in self.refused.items()
        }

    def test_config_is_refused(self, project):
        run_dbt(["seed"])
        results = run_dbt(["snapshot"], expect_pass=False)
        messages = {r.node.name: r.message for r in results}
        for key in self.refused:
            assert f"'{key}' cannot be set on a snapshot" in messages[f"snap_{key}"]


class BaseExternalSnapshot(BaseSnapshotLifecycle):
    database_config = f"catalog='{EXTERNAL_CATALOG}', database='{EXTERNAL_DATABASE}',"

    @pytest.fixture(scope="class")
    def snapshots(self):
        valid_to_current = (
            f'dbt_valid_to_current="{self.valid_to_current}",' if self.valid_to_current else ""
        )
        return {
            "snap.sql": snapshot_sql.format(
                alias=self.alias,
                unique_key=self.unique_key,
                strategy=self.strategy,
                hard_deletes=self.hard_deletes,
                extra_config=self.database_config + self.extra_config + valid_to_current,
            )
        }

    @pytest.fixture(scope="class", autouse=True)
    def setup_external_catalog(self, project):
        if project.adapter.is_before_version("4.1.0"):
            pytest.skip("snapshots in an external catalog need StarRocks >= 4.1")
        project.run_sql(f"""
            CREATE DATABASE IF NOT EXISTS {EXTERNAL_CATALOG}.{EXTERNAL_DATABASE}
            PROPERTIES ("location" = "s3://warehouse/{EXTERNAL_DATABASE}")
        """)
        yield
        project.run_sql(f"DROP TABLE IF EXISTS {self.snapshot_relation(project)} FORCE")
        project.run_sql(f"DROP DATABASE IF EXISTS {EXTERNAL_CATALOG}.{EXTERNAL_DATABASE} FORCE")

    @pytest.fixture(autouse=True)
    def drop_snapshot(self, project):
        project.run_sql(f"drop table if exists {self.snapshot_relation(project)} force")

    def snapshot_relation(self, project):
        return project.adapter.Relation.create(
            database=EXTERNAL_CATALOG, schema=EXTERNAL_DATABASE, identifier=self.alias
        )

    def table_names(self, project):
        return {
            row[0]
            for row in project.run_sql(
                f"select table_name from {EXTERNAL_CATALOG}.information_schema.tables"
                f" where table_schema = '{EXTERNAL_DATABASE}'",
                fetch="all",
            )
        }


class TestExternalSnapshotLifecycle(BaseExternalSnapshot):
    def iceberg_snapshot_count(self, project):
        relation = self.snapshot_relation(project)
        metadata = relation.incorporate(path={"identifier": f"{self.alias}$snapshots"})
        return project.run_sql(f"select count(*) from {metadata}", fetch="one")[0]

    def test_no_op_run_commits_nothing(self, project):
        run_dbt(["seed"])
        self.snapshot(project, "v1")
        self.snapshot(project, "v2")
        before = self.iceberg_snapshot_count(project)
        self.snapshot(project, "v2")
        assert self.iceberg_snapshot_count(project) == before

    def test_repairs_interrupted_merge(self, project):
        run_dbt(["seed"])
        self.snapshot(project, "v1")
        self.snapshot(project, "v2")
        relation = self.snapshot_relation(project)
        # The state a run leaves when it stops between the merge's INSERT and DELETE: 2's
        # first version is both closed and current.
        columns = [row[0] for row in project.run_sql(f"describe {relation}", fetch="all")]
        select = ", ".join("null" if c == "dbt_valid_to" else f"`{c}`" for c in columns)
        project.run_sql(
            f"insert into {relation} select {select} from {relation}"
            " where id = 2 and dbt_valid_to is not null"
        )
        assert self.rows(project) == [(1, 1), (2, 0), (2, 1), (2, 1), (3, 0), (4, 1)]

        self.snapshot(project, "v2")
        assert self.rows(project) == self.expected_v2


class TestExternalSnapshotHardDeletesIgnore(BaseExternalSnapshot, BaseSnapshotHardDeletesIgnore):
    pass


class TestExternalSnapshotCheckStrategy(BaseExternalSnapshot, BaseSnapshotCheckStrategy):
    # A reserved word: the merge's DELETE refers to the table by name.
    alias = "order"


class TestExternalSnapshotMultiUniqueKey(BaseExternalSnapshot, BaseSnapshotMultiUniqueKey):
    pass


class TestExternalSnapshotCustomColumnNames(BaseExternalSnapshot, BaseSnapshotCustomColumnNames):
    pass


class TestExternalSnapshotDbtValidToCurrent(BaseExternalSnapshot, BaseSnapshotDbtValidToCurrent):
    valid_to_current = "cast('2099-12-31' as datetime)"


class TestExternalSnapshotFarFutureValidToCurrentRefused(BaseExternalSnapshot):
    """StarRocks finds no Iceberg rows equal to a timestamp past the int64 nanosecond range."""

    valid_to_current = "cast('9999-12-31' as datetime)"

    def test_snapshot_lifecycle(self, project):
        run_dbt(["seed"])
        results = run_dbt(["snapshot"], expect_pass=False)
        assert "later than 2262-04-11 23:47:16" in results[0].message


class TestExternalSnapshotNotNullSource(BaseExternalSnapshot, BaseSnapshotNotNullSource):
    pass


class TestExternalSnapshotNewRecordMode(BaseExternalSnapshot, BaseSnapshotNewRecordMode):
    pass
