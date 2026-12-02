"""PyTest for ingest/raw_serde.py with a fake Glue client (no AWS)."""

import copy
import io

from ingest import raw_serde

LAZY = {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", "Parameters": {"field.delim": ","}}


def sd(serde=LAZY, types=("string", "bigint", "bigint")):
    cols = [{"Name": n, "Type": t} for n, t in zip(["small unit installation postcode", "jan 2011 - installation quantity", "total installation quantity"], types)]
    return {"Columns": cols, "Location": "s3://lake/raw/cer/x/", "SerdeInfo": copy.deepcopy(serde), "Parameters": {}}


class FakeGlue:
    def __init__(self):
        self.table = {"Name": "solar_pv_installations", "DatabaseName": "solar_raw", "CreateTime": "x",
                      "StorageDescriptor": sd(), "PartitionKeys": [{"Name": "load_date", "Type": "string"}],
                      "Parameters": {"classification": "csv"}}
        self.partitions = [{"Values": ["2026-11-03"], "StorageDescriptor": sd(), "CreationTime": "x"}]
        self.updated_table = None
        self.updated_partitions = []

    def get_table(self, DatabaseName, Name):
        return {"Table": copy.deepcopy(self.table)}

    def update_table(self, DatabaseName, TableInput):
        assert "CreateTime" not in TableInput and "DatabaseName" not in TableInput  # API would refuse these
        self.updated_table = TableInput

    def batch_update_partition(self, DatabaseName, TableName, Entries):
        assert "CreationTime" not in Entries[0]["PartitionInput"]
        self.updated_partitions += Entries

    def get_paginator(self, op):
        fake = self

        class P:
            def paginate(self, **kw):
                if op == "get_partitions":
                    return [{"Partitions": copy.deepcopy(fake.partitions)}]
                return [{"TableList": [{"Name": fake.table["Name"]}]}]

        return P()


def test_fixes_table_and_partitions():
    glue = FakeGlue()
    result = raw_serde.fix_all(glue)
    assert result == [{"table": "solar_pv_installations", "table_updated": True, "partitions_updated": 1}]
    new_sd = glue.updated_table["StorageDescriptor"]
    assert new_sd["SerdeInfo"]["SerializationLibrary"].endswith("OpenCSVSerde")
    assert new_sd["SerdeInfo"]["Parameters"]["quoteChar"] == '"'
    assert {c["Type"] for c in new_sd["Columns"]} == {"string"}
    assert glue.updated_table["Parameters"]["skip.header.line.count"] == "1"
    part_sd = glue.updated_partitions[0]["PartitionInput"]["StorageDescriptor"]
    assert part_sd["SerdeInfo"]["SerializationLibrary"].endswith("OpenCSVSerde")


def test_second_run_changes_nothing():
    glue = FakeGlue()
    glue.table["StorageDescriptor"] = raw_serde.fixed_descriptor(glue.table["StorageDescriptor"])
    glue.partitions[0]["StorageDescriptor"] = raw_serde.fixed_descriptor(glue.partitions[0]["StorageDescriptor"])
    assert raw_serde.fix_all(glue) == [{"table": "solar_pv_installations", "table_updated": False, "partitions_updated": 0}]
    assert glue.updated_table is None


class FakeS3:
    """Two load_date folders; the newer file has one extra month column."""

    def __init__(self):
        self.files = {
            "raw/cer/solar_pv_installations/load_date=2026-11-03/f.csv": "Small Unit Installation Postcode,Jan 2011 - Installation Quantity,Total\n2000,1,1\n",
            "raw/cer/solar_pv_installations/load_date=2026-12-01/f.csv": "Small Unit Installation Postcode,Jan 2011 - Installation Quantity,Feb 2011 - Installation Quantity,Total\n2000,1,1,2\n",
        }

    def get_paginator(self, op):
        fake = self

        class P:
            def paginate(self, Bucket, Prefix, Delimiter):
                folders = sorted({k[: k.index("/", len(Prefix)) + 1] for k in fake.files if k.startswith(Prefix)})
                return [{"CommonPrefixes": [{"Prefix": f} for f in folders]}]

        return P()

    def list_objects_v2(self, Bucket, Prefix):
        return {"Contents": [{"Key": k} for k in self.files if k.startswith(Prefix)]}

    def get_object(self, Bucket, Key, Range=None):
        return {"Body": io.BytesIO(self.files[Key].encode("utf-8"))}


def test_adds_partition_the_crawler_skipped():
    glue = FakeGlue()
    created = []
    glue.batch_create_partition = lambda DatabaseName, TableName, PartitionInputList: created.extend(PartitionInputList)
    result = raw_serde.fix_all(glue, s3=FakeS3(), bucket="lake")[0]
    assert result["partitions_added"] == ["2026-12-01"]
    part = created[0]
    assert part["Values"] == ["2026-12-01"]
    assert part["StorageDescriptor"]["Location"] == "s3://lake/raw/cer/solar_pv_installations/load_date=2026-12-01/"
    assert [c["Name"] for c in part["StorageDescriptor"]["Columns"]] == [
        "small_unit_installation_postcode", "jan_2011___installation_quantity",
        "feb_2011___installation_quantity", "total"]
    assert part["StorageDescriptor"]["SerdeInfo"]["SerializationLibrary"].endswith("OpenCSVSerde")
    assert result["table_columns"] == 4  # table follows the newest file


def test_column_name_matches_crawler_style():
    assert raw_serde.column_name("Jan 2011 - Installation Quantity") == "jan_2011___installation_quantity"
