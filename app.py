#!/usr/bin/env python3
"""CDK App entry point for the AWS Real-Time ETL Pipeline."""
import aws_cdk as cdk

from infrastructure.stacks.streaming_stack import StreamingStack

app = cdk.App()

env = cdk.Environment(
    account=app.node.try_get_context("account"),
    region=app.node.try_get_context("region") or "us-east-1",
)

streaming_stack = StreamingStack(
    app,
    "StreamingStack",
    env=env,
    description="Real-time ETL pipeline: Kinesis → Lambda → Glue Streaming → Iceberg on S3",
)

cdk.Tags.of(app).add("Project", "aws-realtime-etl-pipeline")
cdk.Tags.of(app).add("Owner", "data-engineering")
cdk.Tags.of(app).add("Environment", app.node.try_get_context("environment") or "dev")
cdk.Tags.of(app).add("CostCenter", "data-platform")

app.synth()
