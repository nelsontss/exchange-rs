# AWS public demo

Use AWS CloudShell once to provision the host. GitHub Actions builds the ARM64
release on demand and after successful main CI once configured. It uses GitHub
OIDC, a private S3 bucket and a host poller. No SSH, public IPv4, NAT gateway or
AWS access key is needed. Anyone who can change main can deploy code as root
on this demo VM. Protect main and use synthetic accounts only.

## Before provisioning

- Check the [T4g.small trial](https://aws.amazon.com/ec2/faqs/) in your account.
  The offer covers 750 aggregate instance hours per month through December 31,
  2027. Standard CPU credits limit sustained CPU. The 18 GiB gp3 root disk
  costs about $1.44/month at $0.08/GiB in us-east-1. S3 storage, requests,
  transfers, taxes and other usage can add charges. Configure a billing alert.
  There is no hard $2 cap.
- Review [the benchmark](../../docs/t4g-small-benchmark.md). This deployment
  updates synthetic prices every 1.25 seconds, reprices quotes every 2.5 seconds
  and targets one IOC order every 2.5 seconds on average. Quotes are refreshed
  after 15 seconds at the next reprice. Monitor disk growth and resting orders.
  The encrypted disk survives reboots and
  deployments but is deleted on termination. There are no automated backups.
- Ensure CloudShell permissions for IAM, EC2, S3, SSM public parameters and
  CloudFormation. The stack reuses a GitHub OIDC provider when present.

## Launch

In CloudShell, run these commands from a new directory. Inspect the files
before confirming the create operation.

```bash
git clone --depth 1 https://github.com/nelsontss/exchange-rs.git
cd exchange-rs
bash deploy/aws/setup.sh
```

Set repository **Actions variables** under Settings → Secrets and variables →
Actions → Variables. Use stack output `Role` for `AWS_EXCHANGE_ROLE` and
`Bucket` for `AWS_EXCHANGE_BUCKET`. Then run **AWS exchange** on main.
Without both variables set, an unconfigured manual run only checks the build.
The published release runs the UI, services, PostgreSQL, Kafka, two spread
clients and one flow client. The Actions summary links to the live book after
the host reports ready and the runner verifies it.

The temporary [Quick Tunnel](https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/)
address can change after a reboot. To retrieve it from CloudShell, use:

```bash
bucket=$(aws cloudformation describe-stacks --region us-east-1 --stack-name exchange-demo --query "Stacks[0].Outputs[?OutputKey=='Bucket'].OutputValue | [0]" --output text)
aws s3 cp "s3://$bucket/status" - --region us-east-1
```

If provisioning fails, inspect CloudFormation events in us-east-1. For a
missing status object check the instance system log and EC2 status checks.
The host polls every minute over IPv6. First boot requires Amazon Linux
repository access, S3 and IPv6 connectivity to Cloudflare. The status object
records the last successful activation, not ongoing availability.

## Tear down

Remove the two GitHub variables to disable publishing. Back up any wanted
data before deleting anything. Stop the instance, empty the dedicated release
bucket, then delete the exchange-demo stack in CloudFormation. Stopping alone
leaves storage billable. If other projects started sharing an OIDC provider
created by this stack, preserve that provider before deletion.

## Monthly AWS budget

In the same CloudShell checkout, run `bash deploy/aws/budget.sh` after provisioning.
Enter the alert address at the prompt. The separate `exchange-budget` stack
emails at 75% and 100% of USD 2 in monthly actual account costs. At the 100%
threshold AWS Budgets automatically initiates a stop of the exchange instance
only. Other services contribute to the threshold. Prior spend this month counts.
The script displays the resulting budget and action. Check the target instance
and automatic approval. Re-run after replacing the VM.

Billing updates can lag. EBS and S3 continue accruing charges after a stop.
This is not a hard cap. Review the [budget action pricing](https://aws.amazon.com/aws-cost-management/aws-budgets/pricing/)
if the account already has two action-enabled budgets. Delete the
`exchange-budget` stack separately when retiring the demo.
