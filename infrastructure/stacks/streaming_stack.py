"""CDK Stack for the Real-Time Streaming ETL pipeline."""
from __future__ import annotations

import aws_cdk as cdk
from aws_cdk import (
    aws_cloudwatch as cw,
    aws_cloudwatch_actions as cw_actions,
    aws_glue as glue,
    aws_iam as iam,
    aws_kinesis as kinesis,
    aws_lambda as _lambda,
    aws_lambda_event_sources as lambda_events,
    aws_s3 as s3,
    aws_s3_assets as s3_assets,
    aws_sns as sns,
    aws_sqs as sqs,
)
from constructs import Construct


class StreamingStack(cdk.Stack):
    """
    Provisions the complete real-time ETL streaming infrastructure:
    Kinesis Data Stream → Lambda consumer → DLQ
                       → Glue Streaming → Iceberg on S3
    """

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ── Kinesis Data Stream ────────────────────────────────────────────────
        self.stream = kinesis.Stream(
            self,
            "EventStream",
            stream_name="realtime-event-stream",
            shard_count=4,
            retention_period=cdk.Duration.hours(24),
            encryption=kinesis.StreamEncryption.KMS,
            stream_mode=kinesis.StreamMode.PROVISIONED,
        )

        # ── DLQ for invalid records ────────────────────────────────────────────
        self.dlq = sqs.Queue(
            self,
            "InvalidRecordsDlq",
            queue_name="realtime-etl-invalid-records-dlq",
            retention_period=cdk.Duration.days(14),
            encryption=sqs.QueueEncryption.SQS_MANAGED,
            visibility_timeout=cdk.Duration.seconds(300),
        )

        # ── Iceberg Sink S3 Bucket ────────────────────────────────────────────
        self.iceberg_bucket = s3.Bucket(
            self,
            "IcebergSinkBucket",
            bucket_name=f"realtime-etl-iceberg-{self.account}-{self.region}",
            versioned=False,  # Iceberg manages its own versioning
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=cdk.RemovalPolicy.RETAIN,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="TransitionToIA",
                    transitions=[
                        s3.Transition(
                            storage_class=s3.StorageClass.INFREQUENT_ACCESS,
                            transition_after=cdk.Duration.days(30),
                        ),
                        # No Glacier here: Athena can't read table files from it
                    ],
                )
            ],
        )

        # Checkpoint bucket for Glue streaming job
        self.checkpoint_bucket = s3.Bucket(
            self,
            "GlueCheckpointBucket",
            bucket_name=f"realtime-etl-checkpoints-{self.account}-{self.region}",
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        # cdk deploy uploads the job script, so there is nothing to copy by hand
        job_script = s3_assets.Asset(
            self, "StreamingTransformScript", path="glue_jobs/streaming_transform.py"
        )

        database = glue.CfnDatabase(
            self,
            "RealtimeDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(name="realtime_etl"),
        )

        # ── Lambda IAM Role ────────────────────────────────────────────────────
        lambda_role = iam.Role(
            self,
            "KinesisConsumerRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ],
        )
        self.stream.grant_read(lambda_role)
        self.dlq.grant_send_messages(lambda_role)
        lambda_role.add_to_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
            )
        )

        # ── Lambda Kinesis Consumer ────────────────────────────────────────────
        self.consumer_fn = _lambda.Function(
            self,
            "KinesisConsumerFunction",
            function_name="realtime-etl-kinesis-consumer",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="handler.lambda_handler",
            code=_lambda.Code.from_asset("lambdas/kinesis_consumer"),
            role=lambda_role,
            timeout=cdk.Duration.minutes(5),
            memory_size=1024,
            reserved_concurrent_executions=50,
            environment={
                "DLQ_URL": self.dlq.queue_url,
                "REQUIRED_FIELDS": "event_id,event_type,timestamp",
                "CW_NAMESPACE": "RealtimeETL/Consumer",
                "REGION": self.region,
            },
            tracing=_lambda.Tracing.ACTIVE,
        )

        # Kinesis Event Source Mapping
        self.consumer_fn.add_event_source(
            lambda_events.KinesisEventSource(
                self.stream,
                starting_position=_lambda.StartingPosition.LATEST,
                batch_size=100,
                parallelization_factor=2,
                bisect_batch_on_error=True,
                report_batch_item_failures=True,
                retry_attempts=3,
                max_record_age=cdk.Duration.hours(1),
            )
        )

        # ── Glue IAM Role ──────────────────────────────────────────────────────
        glue_role = iam.Role(
            self,
            "GlueStreamingRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSGlueServiceRole"),
            ],
        )
        self.stream.grant_read(glue_role)
        self.iceberg_bucket.grant_read_write(glue_role)
        self.checkpoint_bucket.grant_read_write(glue_role)
        job_script.grant_read(glue_role)

        glue_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "glue:GetTable",
                    "glue:GetDatabase",
                    "glue:CreateTable",
                    "glue:UpdateTable",
                    "lakeformation:GetDataAccess",
                    "cloudwatch:PutMetricData",
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:PutLogEvents",
                ],
                resources=["*"],
            )
        )

        # Glue takes a single --conf argument, so the settings are chained inside it
        catalog = "spark.sql.catalog.glue_catalog"
        iceberg_settings = [
            "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            f"{catalog}=org.apache.iceberg.spark.SparkCatalog",
            f"{catalog}.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
            f"{catalog}.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
            f"{catalog}.warehouse=s3://{self.iceberg_bucket.bucket_name}/warehouse/",
        ]

        # ── Glue Streaming Job ─────────────────────────────────────────────────
        self.glue_streaming_job = glue.CfnJob(
            self,
            "StreamingTransformJob",
            name="streaming-transform-job",
            role=glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="gluestreaming",
                python_version="3",
                script_location=job_script.s3_object_url,
            ),
            glue_version="4.0",
            worker_type="G.1X",
            number_of_workers=5,
            execution_property=glue.CfnJob.ExecutionPropertyProperty(
                max_concurrent_runs=1,  # streaming job runs continuously
            ),
            default_arguments={
                "--job-type": "streaming",
                "--enable-metrics": "true",
                "--enable-spark-ui": "true",
                "--spark-event-logs-path": f"s3://{self.checkpoint_bucket.bucket_name}/spark-logs/",
                "--enable-continuous-cloudwatch-log": "true",
                "--enable-glue-datacatalog": "true",
                "--datalake-formats": "iceberg",
                "--conf": " --conf ".join(iceberg_settings),
                "--STREAM_ARN": self.stream.stream_arn,
                "--CHECKPOINT_LOCATION": f"s3://{self.checkpoint_bucket.bucket_name}/checkpoints/streaming/",
                "--DATABASE_NAME": database.ref,
                "--TABLE_NAME": "events",
                "--TempDir": f"s3://{self.checkpoint_bucket.bucket_name}/tmp/",
            },
        )

        # ── SNS Topic for Alarms ───────────────────────────────────────────────
        alarm_topic = sns.Topic(
            self,
            "StreamingAlarmTopic",
            topic_name="realtime-etl-alarms",
            display_name="Real-Time ETL Alarms",
        )

        # ── CloudWatch Alarms ──────────────────────────────────────────────────
        iterator_age_metric = cw.Metric(
            namespace="AWS/Kinesis",
            metric_name="GetRecords.IteratorAgeMilliseconds",
            dimensions_map={"StreamName": "realtime-event-stream"},
            statistic="Maximum",
            period=cdk.Duration.minutes(1),
        )

        consumer_lag_alarm = cw.Alarm(
            self,
            "ConsumerLagAlarm",
            alarm_name="realtime-etl-consumer-lag",
            metric=iterator_age_metric,
            threshold=60_000,  # 60 seconds
            evaluation_periods=3,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="Kinesis consumer is more than 60s behind — check Lambda scaling",
            treat_missing_data=cw.TreatMissingData.NOT_BREACHING,
        )
        consumer_lag_alarm.add_alarm_action(cw_actions.SnsAction(alarm_topic))

        lambda_errors_metric = cw.Metric(
            namespace="AWS/Lambda",
            metric_name="Errors",
            dimensions_map={"FunctionName": "realtime-etl-kinesis-consumer"},
            statistic="Sum",
            period=cdk.Duration.minutes(5),
        )

        lambda_error_alarm = cw.Alarm(
            self,
            "LambdaErrorAlarm",
            alarm_name="realtime-etl-lambda-errors",
            metric=lambda_errors_metric,
            threshold=5,
            evaluation_periods=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="Lambda consumer errors exceed threshold",
        )
        lambda_error_alarm.add_alarm_action(cw_actions.SnsAction(alarm_topic))

        # DLQ depth alarm
        dlq_depth_alarm = cw.Alarm(
            self,
            "DlqDepthAlarm",
            alarm_name="realtime-etl-dlq-depth",
            metric=cw.Metric(
                namespace="AWS/SQS",
                metric_name="ApproximateNumberOfMessagesVisible",
                dimensions_map={"QueueName": "realtime-etl-invalid-records-dlq"},
                statistic="Sum",
                period=cdk.Duration.minutes(5),
            ),
            threshold=100,
            evaluation_periods=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="DLQ depth indicates high invalid record rate",
        )
        dlq_depth_alarm.add_alarm_action(cw_actions.SnsAction(alarm_topic))

        # ── CloudWatch Dashboard ───────────────────────────────────────────────
        dashboard = cw.Dashboard(
            self,
            "StreamingDashboard",
            dashboard_name="RealtimeETL-Pipeline",
        )

        dashboard.add_widgets(
            cw.GraphWidget(
                title="Kinesis Iterator Age (ms) — Consumer Lag",
                left=[iterator_age_metric],
                width=8,
            ),
            cw.GraphWidget(
                title="Lambda Consumer Errors",
                left=[lambda_errors_metric],
                width=8,
            ),
            cw.GraphWidget(
                title="DLQ Depth (Invalid Records)",
                left=[
                    cw.Metric(
                        namespace="AWS/SQS",
                        metric_name="ApproximateNumberOfMessagesVisible",
                        dimensions_map={"QueueName": "realtime-etl-invalid-records-dlq"},
                        statistic="Sum",
                        period=cdk.Duration.minutes(1),
                    )
                ],
                width=8,
            ),
        )

        # ── Outputs ────────────────────────────────────────────────────────────
        cdk.CfnOutput(self, "KinesisStreamName", value=self.stream.stream_name)
        cdk.CfnOutput(self, "KinesisStreamArn", value=self.stream.stream_arn)
        cdk.CfnOutput(self, "DlqUrl", value=self.dlq.queue_url)
        cdk.CfnOutput(self, "IcebergBucketName", value=self.iceberg_bucket.bucket_name)
        cdk.CfnOutput(self, "ConsumerFunctionArn", value=self.consumer_fn.function_arn)
        cdk.CfnOutput(self, "GlueJobName", value=self.glue_streaming_job.name or "streaming-transform-job")
        cdk.CfnOutput(self, "AlarmTopicArn", value=alarm_topic.topic_arn)
