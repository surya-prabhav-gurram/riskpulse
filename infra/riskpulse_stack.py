"""
riskpulse_stack.py
==================
AWS CDK (Python) stack for RiskPulse — Real-Time Fraud Risk Scoring Platform.

Provisions:
  VPC, ElastiCache (Redis, 2 shards), Kinesis Data Stream + Firehose,
  Glue ETL Job, S3 (raw, features, dashboard), DynamoDB (WAL + risk_features),
  Lambda (ingest, streaming, score_api), API Gateway (events API + score API),
  CloudFront (dashboard + score API), CloudWatch alarms.
"""

import aws_cdk as cdk
from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
    aws_apigatewayv2 as apigwv2,
    aws_apigatewayv2_integrations as apigw_integrations,
    aws_cloudfront as cloudfront,
    aws_cloudfront_origins as origins,
    aws_cloudwatch as cw,
    aws_cloudwatch_actions as cw_actions,
    aws_dynamodb as dynamodb,
    aws_ec2 as ec2,
    aws_events as events,
    aws_events_targets as events_targets,
    aws_elasticache as elasticache,
    aws_glue as glue,
    aws_iam as iam,
    aws_kinesis as kinesis,
    aws_kinesisfirehose as firehose,
    aws_lambda as lambda_,
    aws_lambda_event_sources as lambda_events,
    aws_s3 as s3,
    aws_s3_deployment as s3_deploy,
    aws_sns as sns,
    aws_sns_subscriptions as sns_subs,
)
from constructs import Construct


class RiskPulseStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # ── VPC ──────────────────────────────────────────────────────────────
        vpc = ec2.Vpc(
            self, "RiskPulseVpc",
            max_azs=2,
            nat_gateways=1,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Public", subnet_type=ec2.SubnetType.PUBLIC, cidr_mask=24
                ),
                ec2.SubnetConfiguration(
                    name="Private", subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS, cidr_mask=24
                ),
            ],
        )

        # Security group for Lambda -> ElastiCache
        lambda_sg = ec2.SecurityGroup(self, "LambdaSG", vpc=vpc, description="RiskPulse Lambda SG")
        redis_sg = ec2.SecurityGroup(self, "RedisSG", vpc=vpc, description="ElastiCache Redis SG")
        redis_sg.add_ingress_rule(lambda_sg, ec2.Port.tcp(6379), "Lambda -> Redis")

        # ── ElastiCache Redis (2 shards for consistent-hashing demo) ─────────
        cache_subnet_group = elasticache.CfnSubnetGroup(
            self, "CacheSubnetGroup",
            description="RiskPulse ElastiCache subnet group",
            subnet_ids=[s.subnet_id for s in vpc.private_subnets],
        )

        # Shard 1
        redis_shard_1 = elasticache.CfnCacheCluster(
            self, "RedisShard1",
            cache_node_type="cache.t3.micro",
            engine="redis",
            num_cache_nodes=1,
            cache_subnet_group_name=cache_subnet_group.ref,
            vpc_security_group_ids=[redis_sg.security_group_id],
        )

        # Shard 2
        redis_shard_2 = elasticache.CfnCacheCluster(
            self, "RedisShard2",
            cache_node_type="cache.t3.micro",
            engine="redis",
            num_cache_nodes=1,
            cache_subnet_group_name=cache_subnet_group.ref,
            vpc_security_group_ids=[redis_sg.security_group_id],
        )

        # Convenience: compose REDIS_NODES env var
        redis_nodes = cdk.Fn.join(",", [
            cdk.Fn.join(":", [redis_shard_1.attr_redis_endpoint_address, "6379"]),
            cdk.Fn.join(":", [redis_shard_2.attr_redis_endpoint_address, "6379"]),
        ])

        # ── DynamoDB ─────────────────────────────────────────────────────────
        wal_table = dynamodb.Table(
            self, "WalTable",
            table_name="riskpulse-wal",
            partition_key=dynamodb.Attribute(name="lsn", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expires_at",
            removal_policy=RemovalPolicy.DESTROY,
        )
        # GSI on status for recovery queries (avoids full scan in production)
        wal_table.add_global_secondary_index(
            index_name="status-timestamp-index",
            partition_key=dynamodb.Attribute(name="status", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="timestamp", type=dynamodb.AttributeType.STRING),
            projection_type=dynamodb.ProjectionType.ALL,
        )

        risk_features_table = dynamodb.Table(
            self, "RiskFeaturesTable",
            table_name="riskpulse-risk-features",
            partition_key=dynamodb.Attribute(name="user_id", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            time_to_live_attribute="expires_at",
            removal_policy=RemovalPolicy.DESTROY,
        )

        # ── Kinesis Data Stream ───────────────────────────────────────────────
        txn_stream = kinesis.Stream(
            self, "TxnStream",
            stream_name="riskpulse-txn-events",
            shard_count=2,
            retention_period=Duration.hours(24),
        )

        # ── S3 Buckets ────────────────────────────────────────────────────────
        account_id = self.account
        region = self.region

        raw_bucket = s3.Bucket(
            self, "RawBucket",
            bucket_name=f"riskpulse-raw-{account_id}-{region}",
            lifecycle_rules=[
                s3.LifecycleRule(expiration=Duration.days(90))
            ],
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        features_bucket = s3.Bucket(
            self, "FeaturesBucket",
            bucket_name=f"riskpulse-features-{account_id}-{region}",
            lifecycle_rules=[
                s3.LifecycleRule(expiration=Duration.days(180))
            ],
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        dashboard_bucket = s3.Bucket(
            self, "DashboardBucket",
            bucket_name=f"riskpulse-dashboard-{account_id}-{region}",
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        # ── Kinesis Firehose -> S3 ────────────────────────────────────────────
        firehose_role = iam.Role(
            self, "FirehoseRole",
            assumed_by=iam.ServicePrincipal("firehose.amazonaws.com"),
        )
        raw_bucket.grant_read_write(firehose_role)

        delivery_stream = firehose.CfnDeliveryStream(
            self, "TxnFirehose",
            delivery_stream_name="riskpulse-txn-firehose",
            delivery_stream_type="KinesisStreamAsSource",
            kinesis_stream_source_configuration=firehose.CfnDeliveryStream.KinesisStreamSourceConfigurationProperty(
                kinesis_stream_arn=txn_stream.stream_arn,
                role_arn=firehose_role.role_arn,
            ),
            s3_destination_configuration=firehose.CfnDeliveryStream.S3DestinationConfigurationProperty(
                bucket_arn=raw_bucket.bucket_arn,
                role_arn=firehose_role.role_arn,
                prefix="raw/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/",
                error_output_prefix="errors/",
                buffering_hints=firehose.CfnDeliveryStream.BufferingHintsProperty(
                    interval_in_seconds=300,
                    size_in_m_bs=128,
                ),
                compression_format="GZIP",
            ),
        )
        txn_stream.grant_read(firehose_role)

        # ── Glue ETL Job ──────────────────────────────────────────────────────
        glue_script_bucket = s3.Bucket(
            self, "GlueScriptBucket",
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )
        glue_script_deploy = s3_deploy.BucketDeployment(
            self, "GlueScriptDeploy",
            sources=[s3_deploy.Source.asset("../glue")],
            destination_bucket=glue_script_bucket,
            destination_key_prefix="scripts/",
        )

        glue_role = iam.Role(
            self, "GlueRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSGlueServiceRole"),
            ],
        )
        raw_bucket.grant_read(glue_role)
        features_bucket.grant_read_write(glue_role)
        risk_features_table.grant_read_write_data(glue_role)

        glue_job = glue.CfnJob(
            self, "BaselineAggregationJob",
            name="riskpulse-baseline-aggregation",
            role=glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{glue_script_bucket.bucket_name}/scripts/baseline_aggregation_job.py",
            ),
            glue_version="4.0",
            number_of_workers=2,
            worker_type="G.1X",
            default_arguments={
                "--job-language": "python",
                "--raw_bucket": raw_bucket.bucket_name,
                "--features_bucket": features_bucket.bucket_name,
                "--dynamodb_table": risk_features_table.table_name,
                "--aws_region": region,
                "--enable-metrics": "",
                "--enable-continuous-cloudwatch-log": "true",
            },
        )

        # ── Lambda Layer reference (shard-router-layer.jar) ───────────────────
        # The layer is built by scripts/build.sh and uploaded separately.
        # In CDK we reference it by ARN parameter to decouple build from deploy.
        layer_arn_param = cdk.CfnParameter(
            self, "ShardRouterLayerArn",
            type="String",
            description="ARN of the shard-router Lambda Layer (built by scripts/build.sh)",
            default="arn:aws:lambda:us-east-1:000000000000:layer:shard-router:1",
        )

        shard_router_layer = lambda_.LayerVersion.from_layer_version_arn(
            self, "ShardRouterLayer", layer_arn_param.value_as_string
        )

        # ── Common Lambda env / role ──────────────────────────────────────────
        lambda_role = iam.Role(
            self, "LambdaRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaVPCAccessExecutionRole"
                ),
            ],
        )
        txn_stream.grant_read_write(lambda_role)
        wal_table.grant_read_write_data(lambda_role)
        risk_features_table.grant_read_data(lambda_role)
        # Custom RiskPulse metrics (streaming latency, block rate, WAL pending)
        lambda_role.add_to_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],  # PutMetricData does not support resource scoping
                conditions={"StringEquals": {"cloudwatch:namespace": "RiskPulse"}},
            )
        )

        common_env = {
            "REDIS_NODES": redis_nodes,
            "WAL_TABLE_NAME": wal_table.table_name,
            "WAL_STATUS_INDEX": "status-timestamp-index",
            "RISK_FEATURES_TABLE": risk_features_table.table_name,
            "STREAM_NAME": txn_stream.stream_name,
            "AWS_ACCOUNT_ID": account_id,
            "EMIT_METRICS": "true",
        }

        vpc_config = dict(
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS),
            security_groups=[lambda_sg],
        )

        # ── Ingest Lambda ─────────────────────────────────────────────────────
        ingest_fn = lambda_.Function(
            self, "IngestFn",
            function_name="riskpulse-ingest",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset("../lambda/ingest"),
            timeout=Duration.seconds(10),
            memory_size=256,
            role=lambda_role,
            environment=common_env,
            **vpc_config,
        )

        # ── Streaming Consumer Lambda ─────────────────────────────────────────
        streaming_fn = lambda_.Function(
            self, "StreamingFn",
            function_name="riskpulse-streaming",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset("../lambda/streaming"),
            timeout=Duration.seconds(60),
            memory_size=512,
            role=lambda_role,
            layers=[shard_router_layer],
            environment=common_env,
            **vpc_config,
        )
        streaming_fn.add_event_source(
            lambda_events.KinesisEventSource(
                txn_stream,
                starting_position=lambda_.StartingPosition.TRIM_HORIZON,
                batch_size=100,
                max_batching_window=Duration.seconds(1),
                bisect_batch_on_error=True,
                retry_attempts=3,
                report_batch_item_failures=True,
            )
        )

        # ── Score API Lambda ──────────────────────────────────────────────────
        score_fn = lambda_.Function(
            self, "ScoreFn",
            function_name="riskpulse-score-api",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset("../lambda/score_api"),
            timeout=Duration.seconds(5),   # <50ms budget enforced here
            memory_size=512,
            role=lambda_role,
            layers=[shard_router_layer],
            environment=common_env,
            **vpc_config,
        )
        risk_features_table.grant_read_data(score_fn)

        # ── WAL Monitor Lambda (scheduled) ────────────────────────────────────
        # Emits RiskPulse/WalPendingCount every minute so the WAL-pending alarm
        # has data independent of request traffic (critical during an outage).
        # Not in the VPC -- it only talks to DynamoDB + CloudWatch (AWS APIs),
        # so it avoids NAT/ENI cold-start cost.
        wal_monitor_fn = lambda_.Function(
            self, "WalMonitorFn",
            function_name="riskpulse-wal-monitor",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset("../lambda/wal_monitor"),
            timeout=Duration.seconds(30),
            memory_size=128,
            environment={
                "WAL_TABLE_NAME": wal_table.table_name,
                "WAL_STATUS_INDEX": "status-timestamp-index",
            },
        )
        wal_table.grant_read_data(wal_monitor_fn)
        wal_monitor_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["cloudwatch:PutMetricData"],
                resources=["*"],
                conditions={"StringEquals": {"cloudwatch:namespace": "RiskPulse"}},
            )
        )
        events.Rule(
            self, "WalMonitorSchedule",
            rule_name="riskpulse-wal-monitor-schedule",
            schedule=events.Schedule.rate(Duration.minutes(1)),
            targets=[events_targets.LambdaFunction(wal_monitor_fn)],
        )
        events_api = apigwv2.HttpApi(
            self, "EventsApi",
            api_name="riskpulse-events-api",
            cors_preflight=apigwv2.CorsPreflightOptions(
                allow_origins=["*"],
                allow_methods=[apigwv2.CorsHttpMethod.POST],
            ),
        )
        events_api.add_routes(
            path="/events",
            methods=[apigwv2.HttpMethod.POST],
            integration=apigw_integrations.HttpLambdaIntegration("IngestIntegration", ingest_fn),
        )

        # ── API Gateway — Score (read path) ───────────────────────────────────
        score_api = apigwv2.HttpApi(
            self, "ScoreApi",
            api_name="riskpulse-score-api",
        )
        score_api.add_routes(
            path="/score/{user_id}",
            methods=[apigwv2.HttpMethod.GET],
            integration=apigw_integrations.HttpLambdaIntegration("ScoreIntegration", score_fn),
        )
        score_api.add_routes(
            path="/health",
            methods=[apigwv2.HttpMethod.GET],
            integration=apigw_integrations.HttpLambdaIntegration("HealthIntegration", score_fn),
        )

        # ── CloudFront — Dashboard ─────────────────────────────────────────────
        # Origin Access Identity (OAI) locks the dashboard S3 bucket so it is
        # only reachable through CloudFront, not via a public bucket URL. (OAI is
        # the stable, long-supported construct; the newer OAC API varies across
        # aws-cdk-lib versions, so OAI keeps synth reproducible against the pin.)
        oai = cloudfront.OriginAccessIdentity(self, "DashboardOAI")
        dashboard_distribution = cloudfront.Distribution(
            self, "DashboardDistribution",
            default_behavior=cloudfront.BehaviorOptions(
                origin=origins.S3Origin(
                    dashboard_bucket, origin_access_identity=oai
                ),
                viewer_protocol_policy=cloudfront.ViewerProtocolPolicy.REDIRECT_TO_HTTPS,
                cache_policy=cloudfront.CachePolicy.CACHING_DISABLED,
            ),
            default_root_object="index.html",
            error_responses=[
                cloudfront.ErrorResponse(
                    http_status=403,
                    response_http_status=200,
                    response_page_path="/index.html",
                )
            ],
        )

        # Deploy dashboard static assets, plus a generated config.js that
        # injects the live score API URL so the dashboard can poll /health.
        s3_deploy.BucketDeployment(
            self, "DashboardDeploy",
            sources=[
                s3_deploy.Source.asset("../dashboard"),
                s3_deploy.Source.data(
                    "config.js",
                    cdk.Fn.join("", [
                        "window.SCORE_API_URL = '", score_api.url or "", "';",
                    ]),
                ),
            ],
            destination_bucket=dashboard_bucket,
            distribution=dashboard_distribution,
        )

        # ── SNS Alert Topic ───────────────────────────────────────────────────
        alert_topic = sns.Topic(self, "AlertTopic", topic_name="riskpulse-alerts")

        # ── CloudWatch Alarms ─────────────────────────────────────────────────
        # 1. Streaming batch failures
        cw.Alarm(
            self, "StreamingFailuresAlarm",
            alarm_name="riskpulse-streaming-failures",
            metric=cw.Metric(
                namespace="RiskPulse",
                metric_name="StreamingBatchFailures",
                statistic="Sum",
                period=Duration.minutes(5),
            ),
            threshold=10,
            evaluation_periods=1,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            alarm_description="Streaming consumer batch failures in last 5 minutes",
        ).add_alarm_action(cw_actions.SnsAction(alert_topic))

        # 2. Score API p99 latency > 40ms (warning before 50ms budget breach)
        cw.Alarm(
            self, "ScoreLatencyAlarm",
            alarm_name="riskpulse-score-latency-p99",
            metric=score_fn.metric_duration(statistic="p99"),
            threshold=40,
            evaluation_periods=3,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="Score API p99 latency approaching 50ms auth window budget",
        ).add_alarm_action(cw_actions.SnsAction(alert_topic))

        # 3. WAL pending count > 100 (recovery lag)
        cw.Alarm(
            self, "WalPendingAlarm",
            alarm_name="riskpulse-wal-pending-high",
            metric=cw.Metric(
                namespace="RiskPulse",
                metric_name="WalPendingCount",
                statistic="Maximum",
                period=Duration.minutes(5),
            ),
            threshold=100,
            evaluation_periods=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="WAL has >100 pending entries -- Redis recovery may be lagging",
        ).add_alarm_action(cw_actions.SnsAction(alert_topic))

        # 4. Block rate spike (possible false-positive wave or scoring bug)
        cw.Alarm(
            self, "BlockRateAlarm",
            alarm_name="riskpulse-block-rate-spike",
            metric=cw.Metric(
                namespace="RiskPulse",
                metric_name="BlockRatePercent",
                statistic="Average",
                period=Duration.minutes(10),
            ),
            threshold=20,
            evaluation_periods=2,
            comparison_operator=cw.ComparisonOperator.GREATER_THAN_THRESHOLD,
            alarm_description="Block rate >20%: possible false-positive wave or scoring model issue",
        ).add_alarm_action(cw_actions.SnsAction(alert_topic))

        # ── Outputs ───────────────────────────────────────────────────────────
        cdk.CfnOutput(self, "EventsApiUrl", value=events_api.url or "", description="Ingest endpoint")
        cdk.CfnOutput(self, "ScoreApiUrl", value=score_api.url or "", description="Score endpoint")
        cdk.CfnOutput(self, "DashboardUrl",
                      value=f"https://{dashboard_distribution.distribution_domain_name}",
                      description="Ops dashboard URL")
        cdk.CfnOutput(self, "RawBucketName", value=raw_bucket.bucket_name)
        cdk.CfnOutput(self, "FeaturesBucketName", value=features_bucket.bucket_name)
        cdk.CfnOutput(self, "WalTableName", value=wal_table.table_name)
        cdk.CfnOutput(self, "RiskFeaturesTableName", value=risk_features_table.table_name)
        cdk.CfnOutput(self, "TxnStreamName", value=txn_stream.stream_name)
        cdk.CfnOutput(self, "GlueJobName", value=glue_job.name or "")
