"""Phase 2: %sendmail replacement."""
import json
import logging

import boto3
import pytest
from moto import mock_aws

from migration.utils.alerting import AlertError, send_alert


def test_log_backend_is_default_locally(settings, caplog):
    with caplog.at_level(logging.INFO, logger="migration.alerting"):
        a = send_alert(settings, settings.email_oncall, "BATCH FAILURE: B1 at step 2", "Step 2 failed",
                       severity="error")
    assert a.severity == "ERROR"
    assert "BATCH FAILURE: B1 at step 2" in caplog.text


@mock_aws
def test_sns_backend_routes_by_distribution_list(settings, monkeypatch):
    sns = boto3.client("sns", region_name="us-east-1")
    sqs = boto3.client("sqs", region_name="us-east-1")
    topics, queues = {}, {}
    for lst in ("ONCALL", "DL"):
        topics[lst] = sns.create_topic(Name=f"alerts-{lst.lower()}")["TopicArn"]
        q = sqs.create_queue(QueueName=f"q-{lst.lower()}")["QueueUrl"]
        arn = sqs.get_queue_attributes(QueueUrl=q, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sns.subscribe(TopicArn=topics[lst], Protocol="sqs", Endpoint=arn)
        queues[lst] = q
        monkeypatch.setenv(f"ALERT_TOPIC_{lst}", topics[lst])

    send_alert(settings, settings.email_oncall, "BATCH FAILURE", "Step 1 failed", "CRITICAL",
               job="run_daily_banking", backend="sns", sns_client=sns)
    send_alert(settings, settings.email_dl, "Batch B1: 4 pass / 0 fail", backend="sns", sns_client=sns)

    on = sqs.receive_message(QueueUrl=queues["ONCALL"], MaxNumberOfMessages=10)["Messages"]
    dl = sqs.receive_message(QueueUrl=queues["DL"], MaxNumberOfMessages=10)["Messages"]
    assert len(on) == 1 and len(dl) == 1
    env = json.loads(on[0]["Body"])
    assert env["Subject"] == "BATCH FAILURE"
    assert env["MessageAttributes"]["severity"]["Value"] == "CRITICAL"
    assert "Step 1 failed" in env["Message"] and '"job": "run_daily_banking"' in env["Message"]


@mock_aws
def test_sns_failure_is_loud(settings, monkeypatch):
    monkeypatch.delenv("ALERT_TOPIC_ARN", raising=False)
    monkeypatch.delenv("ALERT_TOPIC_ONCALL", raising=False)
    with pytest.raises(AlertError, match="no SNS topic"):
        send_alert(settings, settings.email_oncall, "x", backend="sns",
                   sns_client=boto3.client("sns", region_name="us-east-1"))
    monkeypatch.setenv("ALERT_TOPIC_ARN", "arn:aws:sns:us-east-1:123456789012:missing")
    with pytest.raises(AlertError, match="SNS publish failed"):
        send_alert(settings, settings.email_oncall, "x", backend="sns",
                   sns_client=boto3.client("sns", region_name="us-east-1"))
    with pytest.raises(ValueError):
        send_alert(settings, "", "x")
