"""AWS CDK v2 stack definition for the Shopify CoDi-via-Pey connector (V2 hardened)."""

from __future__ import annotations

from pathlib import Path

from aws_cdk import (
    CfnOutput,
    Duration,
    RemovalPolicy,
    Stack,
)
from aws_cdk import (
    aws_apigatewayv2 as apigwv2,
)
from aws_cdk import (
    aws_apigatewayv2_authorizers as apigwv2_authorizers,
)
from aws_cdk import (
    aws_apigatewayv2_integrations as apigwv2_integrations,
)
from aws_cdk import (
    aws_dynamodb as ddb,
)
from aws_cdk import (
    aws_iam as iam,
)
from aws_cdk import (
    aws_kms as kms,
)
from aws_cdk import (
    aws_lambda as lambda_,
)
from aws_cdk import (
    aws_scheduler as scheduler,
)
from constructs import Construct


class ShopifyCodiStack(Stack):
    """Single-table DynamoDB + ARM64 Py3.13 Lambda + HTTP API v2 + KMS + EventBridge Scheduler."""

    def __init__(self, scope: Construct, construct_id: str, **kwargs: object) -> None:
        super().__init__(scope, construct_id, **kwargs)

        src_dir = Path(__file__).resolve().parent.parent / "src"
        lambda_code = lambda_.Code.from_asset(str(src_dir))

        self.table = ddb.Table(
            self,
            "ShopifyCodiTable",
            partition_key=ddb.Attribute(name="PK", type=ddb.AttributeType.STRING),
            sort_key=ddb.Attribute(name="SK", type=ddb.AttributeType.STRING),
            billing_mode=ddb.BillingMode.PAY_PER_REQUEST,
            point_in_time_recovery_specification=ddb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True
            ),
            time_to_live_attribute="ttl_epoch",
            removal_policy=RemovalPolicy.RETAIN,
        )

        self.table.add_global_secondary_index(
            index_name="GSI1",
            partition_key=ddb.Attribute(name="GSI1PK", type=ddb.AttributeType.STRING),
            sort_key=ddb.Attribute(name="GSI1SK", type=ddb.AttributeType.STRING),
            projection_type=ddb.ProjectionType.ALL,
        )

        self.table.add_global_secondary_index(
            index_name="GSI2",
            partition_key=ddb.Attribute(name="GSI2PK", type=ddb.AttributeType.STRING),
            sort_key=ddb.Attribute(name="GSI2SK", type=ddb.AttributeType.STRING),
            projection_type=ddb.ProjectionType.ALL,
        )

        self.kms_key = kms.Key(
            self,
            "MerchantSecretsKmsKey",
            enable_key_rotation=True,
            alias="alias/shopify-codi-merchant-secrets",
            removal_policy=RemovalPolicy.RETAIN,
            description=(
                "Single CMK for multitenant envelope encryption of merchant credentials in DynamoDB."
            ),
        )

        self.schedule_group = scheduler.ScheduleGroup(
            self,
            "ShopifyCodiReconcileGroup",
            schedule_group_name="ShopifyCodiReconcileGroup",
            removal_policy=RemovalPolicy.RETAIN,
        )

        self.scheduler_invoke_role = iam.Role(
            self,
            "SchedulerInvokeRole",
            assumed_by=iam.ServicePrincipal("scheduler.amazonaws.com"),
        )

        base_env = {
            "DYNAMODB_TABLE_NAME": self.table.table_name,
            "PEY_BASE_URL": "https://api.pey.mx",
            "SHOPIFY_API_VERSION": "2026-10",
            "ALLOW_TEST_ACCOUNT_NULL_ID": "false",
            "OVERPAYMENT_TOLERANCE_CENTAVOS": "0",
            "CODI_CAP_CENTAVOS": "5200000",
            "MTU_ADVISORY_CENTAVOS": "1280000",
            "KMS_KEY_ARN": self.kms_key.key_arn,
            "SECRET_CACHE_TTL_SECONDS": "300",
        }

        self.reconciliation_worker = lambda_.Function(
            self,
            "ReconciliationWorker",
            runtime=lambda_.Runtime.PYTHON_3_13,
            architecture=lambda_.Architecture.ARM_64,
            handler="shopify_codi.handlers.api_handlers.reconcile_worker_handler",
            code=lambda_code,
            timeout=Duration.seconds(45),
            memory_size=256,
            environment={
                **base_env,
                "SCHEDULER_GROUP_NAME": self.schedule_group.schedule_group_name,
                "SCHEDULER_ROLE_ARN": self.scheduler_invoke_role.role_arn,
            },
        )

        self.shopify_webhook_handler = lambda_.Function(
            self,
            "ShopifyWebhookHandler",
            runtime=lambda_.Runtime.PYTHON_3_13,
            architecture=lambda_.Architecture.ARM_64,
            handler="shopify_codi.handlers.api_handlers.orders_create_handler",
            code=lambda_code,
            timeout=Duration.seconds(15),
            memory_size=256,
            environment=dict(base_env),
        )

        self.checkout_session_handler = lambda_.Function(
            self,
            "CheckoutSessionHandler",
            runtime=lambda_.Runtime.PYTHON_3_13,
            architecture=lambda_.Architecture.ARM_64,
            handler="shopify_codi.handlers.api_handlers.checkout_session_handler",
            code=lambda_code,
            timeout=Duration.seconds(15),
            memory_size=256,
            environment={
                **base_env,
                "SCHEDULER_GROUP_NAME": self.schedule_group.schedule_group_name,
                "SCHEDULER_TARGET_LAMBDA_ARN": self.reconciliation_worker.function_arn,
                "SCHEDULER_ROLE_ARN": self.scheduler_invoke_role.role_arn,
            },
        )

        self.pey_webhook_handler = lambda_.Function(
            self,
            "PeyWebhookHandler",
            runtime=lambda_.Runtime.PYTHON_3_13,
            architecture=lambda_.Architecture.ARM_64,
            handler="shopify_codi.handlers.api_handlers.pey_webhook_handler",
            code=lambda_code,
            timeout=Duration.seconds(20),
            memory_size=256,
            environment=dict(base_env),
        )

        for fn in (
            self.shopify_webhook_handler,
            self.checkout_session_handler,
            self.pey_webhook_handler,
            self.reconciliation_worker,
        ):
            self.table.grant_read_write_data(fn)
            self.kms_key.grant_decrypt(fn)

        self.reconciliation_worker.grant_invoke(self.scheduler_invoke_role)

        schedule_arn_pattern = Stack.of(self).format_arn(
            service="scheduler",
            resource="schedule",
            resource_name=f"{self.schedule_group.schedule_group_name}/*",
        )
        scheduler_manage_policy = iam.PolicyStatement(
            actions=[
                "scheduler:CreateSchedule",
                "scheduler:DeleteSchedule",
                "scheduler:GetSchedule",
            ],
            resources=[schedule_arn_pattern],
        )
        scheduler_pass_role_policy = iam.PolicyStatement(
            actions=["iam:PassRole"],
            resources=[self.scheduler_invoke_role.role_arn],
            conditions={
                "StringEquals": {
                    "iam:PassedToService": "scheduler.amazonaws.com",
                }
            },
        )
        for fn in (self.checkout_session_handler, self.reconciliation_worker):
            fn.add_to_role_policy(scheduler_manage_policy)
            fn.add_to_role_policy(scheduler_pass_role_policy)

        self.api = apigwv2.HttpApi(
            self,
            "ShopifyCodiHttpApi",
            api_name="ShopifyCodiHttpApi",
            description=(
                "HTTP API v2 ingress for Shopify webhooks, checkout sessions, "
                "Pey webhooks, and IAM-protected reconciliation."
            ),
            cors_preflight=apigwv2.CorsPreflightOptions(
                allow_origins=["*"],
                allow_methods=[
                    apigwv2.CorsHttpMethod.GET,
                    apigwv2.CorsHttpMethod.POST,
                    apigwv2.CorsHttpMethod.OPTIONS,
                ],
                allow_headers=["Content-Type", "Authorization"],
            ),
        )

        shopify_integration = apigwv2_integrations.HttpLambdaIntegration(
            "ShopifyWebhookIntegration",
            self.shopify_webhook_handler,
            payload_format_version=apigwv2.PayloadFormatVersion.VERSION_2_0,
        )
        pey_integration = apigwv2_integrations.HttpLambdaIntegration(
            "PeyWebhookIntegration",
            self.pey_webhook_handler,
            payload_format_version=apigwv2.PayloadFormatVersion.VERSION_2_0,
        )
        checkout_integration = apigwv2_integrations.HttpLambdaIntegration(
            "CheckoutSessionIntegration",
            self.checkout_session_handler,
            payload_format_version=apigwv2.PayloadFormatVersion.VERSION_2_0,
        )
        reconcile_integration = apigwv2_integrations.HttpLambdaIntegration(
            "ReconcileWorkerIntegration",
            self.reconciliation_worker,
            payload_format_version=apigwv2.PayloadFormatVersion.VERSION_2_0,
        )

        for path in (
            "/webhooks/shopify/orders-create",
            "/webhooks/shopify/orders-cancelled",
            "/webhooks/shopify/draft-orders-create",
        ):
            self.api.add_routes(
                path=path,
                methods=[apigwv2.HttpMethod.POST],
                integration=shopify_integration,
            )

        for path in ("/webhooks/pey", "/webhooks/pey/{shop_domain}"):
            self.api.add_routes(
                path=path,
                methods=[apigwv2.HttpMethod.POST],
                integration=pey_integration,
            )

        for path in (
            "/checkout/session/{order_token}",
            "/checkout/session/{order_token}/status",
            "/checkout/session/by-order/{shopify_order_id}",
        ):
            self.api.add_routes(
                path=path,
                methods=[apigwv2.HttpMethod.GET],
                integration=checkout_integration,
            )

        self.api.add_routes(
            path="/checkout/session/{order_token}/issue",
            methods=[apigwv2.HttpMethod.POST],
            integration=checkout_integration,
        )

        self.api.add_routes(
            path="/reconcile/run",
            methods=[apigwv2.HttpMethod.POST],
            integration=reconcile_integration,
            authorizer=apigwv2_authorizers.HttpIamAuthorizer(),
        )

        CfnOutput(self, "TableName", value=self.table.table_name)
        CfnOutput(self, "ApiUrl", value=self.api.api_endpoint)
        CfnOutput(self, "KmsKeyArn", value=self.kms_key.key_arn)
        CfnOutput(self, "ScheduleGroupName", value=self.schedule_group.schedule_group_name)
