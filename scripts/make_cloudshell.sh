#!/usr/bin/env bash
# Writes infrastructure/cloudshell_setup.sh: the CloudFormation template plus the command that deploys it,
# as one file to paste into AWS CloudShell.  Usage: scripts/make_cloudshell.sh <iam-user-arn> [alert-email]
set -euo pipefail
cd "$(dirname "$0")/.."
cfg() { .venv/bin/python -c "import sys; sys.path.insert(0,'scripts'); from aws_common import load_config as c; print(c()$1)"; }
BUCKET=$(cfg "['s3']['bucket']"); REGION=$(cfg "['aws']['region']")
{
  echo "cat > /tmp/ecommerce-bootstrap.yaml <<'TEMPLATE_END'"
  cat infrastructure/bootstrap.yaml
  echo "TEMPLATE_END"
  echo "aws cloudformation deploy --region $REGION --stack-name ecommerce-etl-bootstrap --template-file /tmp/ecommerce-bootstrap.yaml --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset --parameter-overrides BucketName=$BUCKET DeveloperPrincipalArn=$1 AlertEmail=${2:-}"
  echo "aws cloudformation describe-stacks --region $REGION --stack-name ecommerce-etl-bootstrap --query 'Stacks[0].[StackStatus,Outputs[].OutputValue]' --output text"
} > infrastructure/cloudshell_setup.sh
echo "Wrote infrastructure/cloudshell_setup.sh for bucket $BUCKET in $REGION"
