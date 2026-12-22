"""Settings the streaming job can't start without."""

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Template

from infrastructure.stacks.streaming_stack import StreamingStack


@pytest.fixture(scope="module")
def template():
    return Template.from_stack(StreamingStack(cdk.App(), "TestStack"))


def test_iceberg_is_set_up_before_spark_starts(template):
    (job,) = template.find_resources("AWS::Glue::Job").values()
    args = job["Properties"]["DefaultArguments"]
    conf = str(args["--conf"])
    assert args["--datalake-formats"] == "iceberg"
    assert "IcebergSparkSessionExtensions" in conf
    assert "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog" in conf
    assert "catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog" in conf


def test_job_gets_every_argument_it_reads(template):
    (job,) = template.find_resources("AWS::Glue::Job").values()
    given = set(job["Properties"]["DefaultArguments"])
    assert {"--STREAM_ARN", "--CHECKPOINT_LOCATION", "--DATABASE_NAME", "--TABLE_NAME"} <= given


def test_table_files_never_move_to_glacier(template):
    assert "GLACIER" not in str(template.find_resources("AWS::S3::Bucket"))
