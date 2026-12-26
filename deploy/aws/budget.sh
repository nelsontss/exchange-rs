#!/usr/bin/env bash
# Run in the CloudShell account that owns exchange-demo.
set -euo pipefail
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1 AWS_PAGER=''
account=$(aws sts get-caller-identity --query Account --output text)
instance=$(aws cloudformation describe-stacks --stack-name exchange-demo \
  --query "Stacks[0].Outputs[?OutputKey=='Instance'].OutputValue | [0]" --output text)
[[ $instance =~ ^i-[0-9a-f]{17}$ ]] || { echo "Missing exchange instance" >&2; exit 1; }
echo "Account $account: USD 2 monthly account-wide budget. Automatic stop target: $instance"
echo "Existing spend counts. AWS may stop the demo this month. Disk and S3 remain billable."
read -rp 'Alert email: ' email
[[ -n "$email" ]] || exit 1
aws cloudformation deploy --stack-name exchange-budget --capabilities CAPABILITY_IAM \
  --template-file "$(dirname "$0")/budget.yaml" --no-fail-on-empty-changeset \
  --parameter-overrides "Instance=$instance" "Email=$email"
aws budgets describe-budget --account-id "$account" --budget-name exchange-account-monthly \
  --query 'Budget.{Limit:BudgetLimit,Period:TimeUnit,Spend:CalculatedSpend.ActualSpend}' --output table
aws budgets describe-budget-actions-for-budget --account-id "$account" \
  --budget-name exchange-account-monthly \
  --query 'Actions[].{Approval:ApprovalModel,State:Status,Target:Definition.SsmActionDefinition.InstanceIds[0],Percent:ActionThreshold.ActionThresholdValue}' --output table
