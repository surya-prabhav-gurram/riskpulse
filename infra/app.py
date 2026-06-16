#!/usr/bin/env python3
"""
CDK app entry point for RiskPulse.
The stack definition lives in riskpulse_stack.py -- this file just instantiates it.
"""
import os
import aws_cdk as cdk
from riskpulse_stack import RiskPulseStack

app = cdk.App()
RiskPulseStack(
    app,
    "RiskPulseStack",
    env=cdk.Environment(
        account=os.environ.get("CDK_DEFAULT_ACCOUNT", "123456789012"),
        region=os.environ.get("CDK_DEFAULT_REGION", "us-east-1"),
    ),
)
app.synth()
