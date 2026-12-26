#!/usr/bin/env bash
# Run once from AWS CloudShell. No credentials leave the shell.
set -euo pipefail
export AWS_DEFAULT_REGION=us-east-1 AWS_REGION=us-east-1 AWS_PAGER=''
stack=exchange-demo
account=$(aws sts get-caller-identity --query Account --output text)
provider="arn:aws:iam::$account:oidc-provider/token.actions.githubusercontent.com"
providers=$(aws iam list-open-id-connect-providers --query 'OpenIDConnectProviderList[].Arn' --output text)
if [[ "$providers" != *"$provider"* ]]; then provider=''; fi
echo "Account $account, us-east-1. Confirm T4g trial eligibility and unused hours."
echo "Creates a t4g.small, encrypted 18 GiB gp3, private S3, IPv6 network and IAM roles."
echo "Storage and usage are billable. There is no hard spending cap."
read -rp 'Type deploy to create the stack: ' answer
[[ "$answer" == deploy ]] || exit 1
aws cloudformation create-stack --stack-name "$stack" --template-body "file://$(dirname "$0")/stack.yaml" \
  --capabilities CAPABILITY_IAM --parameters ParameterKey=Repository,ParameterValue=nelsontss@36697946/exchange-rs@1496737177 \
  "ParameterKey=ExistingProvider,ParameterValue=$provider"
aws cloudformation wait stack-create-complete --stack-name "$stack"
aws cloudformation describe-stacks --stack-name "$stack" --query 'Stacks[0].Outputs' --output table
