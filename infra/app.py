#!/usr/bin/env python3
"""
CDK app entry point for RiskPulse.
The stack definition lives in riskpulse_stack.py -- this file just instantiates it.

ENVIRONMENT HANDLING:
  We only bind the stack to a concrete AWS environment (account + region) when
  CDK_DEFAULT_ACCOUNT is actually present -- i.e. when real AWS credentials are
  configured (a normal `cdk deploy`). With no env bound, the stack is
  "environment-agnostic": `cdk synth` runs WITHOUT any AWS calls, so it works in
  CI with no credentials. A hardcoded fake account would instead force context
  lookups (e.g. VPC availability-zone discovery), which fail in CI with
  "Need to perform AWS calls ... but no credentials have been configured".
"""
import os
import aws_cdk as cdk
from riskpulse_stack import RiskPulseStack

app = cdk.App()

account = os.environ.get("CDK_DEFAULT_ACCOUNT")
region = os.environ.get("CDK_DEFAULT_REGION")
env = cdk.Environment(account=account, region=region) if account else None

RiskPulseStack(app, "RiskPulseStack", env=env)
app.synth()
