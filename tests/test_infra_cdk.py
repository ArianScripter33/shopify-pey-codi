"""Offline AWS CDK CloudFormation assertion tests for ShopifyCodiStack (V2 hardened)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from aws_cdk import App
from aws_cdk.assertions import Match, Template

from infra.app import synthesize
from infra.stack import ShopifyCodiStack


def _synth_template() -> tuple[Template, dict[str, Any]]:
    app = App()
    stack = ShopifyCodiStack(app, "ShopifyCodiStack")
    template = Template.from_stack(stack)
    return template, template.to_json()


def _resolve_http_api_routes(
    template_json: dict[str, Any],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Extract (HTTP_METHOD, /path) -> Route Properties from AWS::ApiGatewayV2::Route resources."""
    routes: dict[tuple[str, str], dict[str, Any]] = {}
    for res in template_json["Resources"].values():
        if res["Type"] == "AWS::ApiGatewayV2::Route":
            props = res["Properties"]
            route_key = str(props["RouteKey"])
            if " " in route_key:
                method, path = route_key.split(" ", 1)
                routes[(method.upper(), path)] = props
    return routes


def test_offline_app_synthesize_writes_template(tmp_path: Path) -> None:
    synthesize(tmp_path)
    template_file = tmp_path / "ShopifyCodiStack.template.json"
    assert template_file.is_file()
    parsed = json.loads(template_file.read_text(encoding="utf-8"))
    assert "Resources" in parsed
    assert "Outputs" in parsed


def test_dynamodb_table_schema_pitr_ttl_and_gsis() -> None:
    template, _ = _synth_template()
    template.resource_count_is("AWS::DynamoDB::Table", 1)
    template.has_resource(
        "AWS::DynamoDB::Table",
        {
            "DeletionPolicy": "Retain",
            "UpdateReplacePolicy": "Retain",
            "Properties": {
                "BillingMode": "PAY_PER_REQUEST",
                "KeySchema": [
                    {"AttributeName": "PK", "KeyType": "HASH"},
                    {"AttributeName": "SK", "KeyType": "RANGE"},
                ],
                "AttributeDefinitions": Match.array_with(
                    [
                        {"AttributeName": "PK", "AttributeType": "S"},
                        {"AttributeName": "SK", "AttributeType": "S"},
                        {"AttributeName": "GSI1PK", "AttributeType": "S"},
                        {"AttributeName": "GSI1SK", "AttributeType": "S"},
                        {"AttributeName": "GSI2PK", "AttributeType": "S"},
                        {"AttributeName": "GSI2SK", "AttributeType": "S"},
                    ]
                ),
                "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": True},
                "TimeToLiveSpecification": {
                    "AttributeName": "ttl_epoch",
                    "Enabled": True,
                },
                "GlobalSecondaryIndexes": Match.array_with(
                    [
                        {
                            "IndexName": "GSI1",
                            "KeySchema": [
                                {"AttributeName": "GSI1PK", "KeyType": "HASH"},
                                {"AttributeName": "GSI1SK", "KeyType": "RANGE"},
                            ],
                            "Projection": {"ProjectionType": "ALL"},
                        },
                        {
                            "IndexName": "GSI2",
                            "KeySchema": [
                                {"AttributeName": "GSI2PK", "KeyType": "HASH"},
                                {"AttributeName": "GSI2SK", "KeyType": "RANGE"},
                            ],
                            "Projection": {"ProjectionType": "ALL"},
                        },
                    ]
                ),
            },
        },
    )


def test_four_python_313_arm64_lambdas_with_kms_and_zero_plaintext_secrets() -> None:
    template, tpl_json = _synth_template()
    template.resource_count_is("AWS::Lambda::Function", 4)

    expected_handlers = (
        "shopify_codi.handlers.api_handlers.orders_create_handler",
        "shopify_codi.handlers.api_handlers.checkout_session_handler",
        "shopify_codi.handlers.api_handlers.pey_webhook_handler",
        "shopify_codi.handlers.api_handlers.reconcile_worker_handler",
    )

    for handler in expected_handlers:
        template.has_resource_properties(
            "AWS::Lambda::Function",
            {
                "Runtime": "python3.13",
                "Architectures": ["arm64"],
                "Handler": handler,
                "Environment": {
                    "Variables": Match.object_like(
                        {
                            "PEY_BASE_URL": "https://api.pey.mx",
                            "SHOPIFY_API_VERSION": "2026-10",
                            "ALLOW_TEST_ACCOUNT_NULL_ID": "false",
                            "OVERPAYMENT_TOLERANCE_CENTAVOS": "0",
                            "CODI_CAP_CENTAVOS": "5200000",
                            "MTU_ADVISORY_CENTAVOS": "1280000",
                            "SECRET_CACHE_TTL_SECONDS": "300",
                            "KMS_KEY_ARN": Match.object_like({"Fn::GetAtt": Match.any_value()}),
                        }
                    )
                },
            },
        )

    # Confirm zero plaintext secrets and zero Secrets Manager ARNs in Lambda env vars.
    for res in tpl_json["Resources"].values():
        if res["Type"] == "AWS::Lambda::Function":
            env_vars = res["Properties"]["Environment"]["Variables"]
            for key, val in env_vars.items():
                assert "SECRETSMANAGER" not in str(val).upper()
                if "SECRET" in key or "TOKEN" in key or "KEY" in key:
                    if key == "SECRET_CACHE_TTL_SECONDS":
                        assert val == "300"
                    elif key == "KMS_KEY_ARN":
                        assert isinstance(val, dict) and "Fn::GetAtt" in val
                    else:
                        raise AssertionError(
                            f"Unexpected secret/token/key env var {key}={val!r}"
                        )


def test_http_api_v2_routes_and_iam_protected_reconcile_endpoint() -> None:
    template, tpl_json = _synth_template()
    template.resource_count_is("AWS::ApiGatewayV2::Api", 1)
    template.resource_count_is("AWS::ApiGateway::RestApi", 0)
    template.has_resource_properties(
        "AWS::ApiGatewayV2::Api",
        {
            "Name": "ShopifyCodiHttpApi",
            "ProtocolType": "HTTP",
        },
    )

    routes = _resolve_http_api_routes(tpl_json)
    expected_routes = {
        ("POST", "/webhooks/shopify/orders-create"),
        ("POST", "/webhooks/shopify/orders-cancelled"),
        ("POST", "/webhooks/shopify/draft-orders-create"),
        ("POST", "/webhooks/pey"),
        ("POST", "/webhooks/pey/{shop_domain}"),
        ("GET", "/checkout/session/{order_token}"),
        ("GET", "/checkout/session/by-order/{shopify_order_id}"),
        ("POST", "/checkout/session/{order_token}/issue"),
        ("GET", "/checkout/session/{order_token}/status"),
        ("POST", "/reconcile/run"),
    }
    assert expected_routes.issubset(set(routes.keys()))

    reconcile_props = routes[("POST", "/reconcile/run")]
    assert reconcile_props["AuthorizationType"] == "AWS_IAM"


def test_kms_cmk_and_on_demand_eventbridge_scheduler_replace_secrets_manager_and_polling_rule() -> (
    None
):
    template, tpl_json = _synth_template()

    # Single KMS CMK with rotation enabled and Retain policy; zero Secrets Manager resources/params.
    template.resource_count_is("AWS::KMS::Key", 1)
    template.resource_count_is("AWS::SecretsManager::Secret", 0)
    params = tpl_json.get("Parameters", {})
    assert not any("SecretArn" in k for k in params), f"Legacy SecretsManager params remain: {params}"

    template.has_resource(
        "AWS::KMS::Key",
        {
            "DeletionPolicy": "Retain",
            "UpdateReplacePolicy": "Retain",
            "Properties": {
                "EnableKeyRotation": True,
            },
        },
    )

    # EventBridge Scheduler Group replaces 1-minute AWS::Events::Rule.
    template.resource_count_is("AWS::Scheduler::ScheduleGroup", 1)
    template.resource_count_is("AWS::Events::Rule", 0)
    template.has_resource(
        "AWS::Scheduler::ScheduleGroup",
        {
            "DeletionPolicy": "Retain",
            "Properties": {
                "Name": "ShopifyCodiReconcileGroup",
            },
        },
    )


def test_least_privilege_iam_roles_and_scoped_scheduler_kms_policies() -> None:
    template, tpl_json = _synth_template()
    # 4 Lambda execution roles + 1 SchedulerInvokeRole.
    template.resource_count_is("AWS::IAM::Role", 5)

    scheduler_roles = [
        res
        for logical_id, res in tpl_json["Resources"].items()
        if res["Type"] == "AWS::IAM::Role" and logical_id.startswith("SchedulerInvokeRole")
    ]
    assert len(scheduler_roles) == 1
    assume_doc = json.dumps(scheduler_roles[0]["Properties"]["AssumeRolePolicyDocument"])
    assert "scheduler.amazonaws.com" in assume_doc

    scheduler_actions_seen: set[str] = set()
    pass_role_seen = False
    kms_decrypt_seen = False

    for res in tpl_json["Resources"].values():
        if res["Type"] == "AWS::IAM::Role":
            managed = json.dumps(res["Properties"].get("ManagedPolicyArns", []))
            assert "AdministratorAccess" not in managed
        if res["Type"] == "AWS::IAM::Policy":
            statements = res["Properties"]["PolicyDocument"]["Statement"]
            for stmt in statements:
                actions = stmt["Action"] if isinstance(stmt["Action"], list) else [stmt["Action"]]
                assert "dynamodb:*" not in actions
                assert "scheduler:*" not in actions
                assert "*" not in actions
                resources = (
                    stmt["Resource"] if isinstance(stmt["Resource"], list) else [stmt["Resource"]]
                )
                for r in resources:
                    assert r != "*", f"Wildcard '*' resource not permitted in statement: {stmt}"

                for act in actions:
                    if act.startswith("scheduler:"):
                        scheduler_actions_seen.add(act)
                        assert "schedule/ShopifyCodiReconcileGroup/*" in json.dumps(resources)
                    if act == "iam:PassRole":
                        pass_role_seen = True
                        cond = json.dumps(stmt.get("Condition", {}))
                        assert "scheduler.amazonaws.com" in cond
                    if act == "kms:Decrypt":
                        kms_decrypt_seen = True

    assert {"scheduler:CreateSchedule", "scheduler:DeleteSchedule", "scheduler:GetSchedule"} <= (
        scheduler_actions_seen
    )
    assert pass_role_seen is True
    assert kms_decrypt_seen is True
