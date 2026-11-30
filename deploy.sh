#!/usr/bin/env bash
# Deploy the Manifest MedEx data-quality stack from a single config file.
#
#   cp config.yaml.sample config.yaml     # then edit account, region
#   ./deploy.sh                          # deploy
#   ./deploy.sh --diff                   # preview changes only
#   ./deploy.sh --config other.yaml      # alternate config file
#
# Reads a simple "key: value" YAML file (no library needed), resolves the Dashboards
# role from the current credentials when not provided, optionally validates, builds the
# ECS ingestion worker image in AWS CodeBuild (no local Docker needed), bootstraps CDK
# only if the account/region is not already bootstrapped, then runs cdk deploy with the
# exact -c flags the stack expects. This script is the only supported deployment path.

set -euo pipefail

CONFIG_FILE="config.yaml"
MODE="deploy"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config) CONFIG_FILE="$2"; shift 2 ;;
    --diff)   MODE="diff"; shift ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

cd "$(dirname "$0")"

# ---- helpers -----------------------------------------------------------------------

die()  { echo "ERROR: $*" >&2; exit 1; }
info() { echo "==> $*"; }
warn() { echo "WARNING: $*" >&2; }

need() { command -v "$1" >/dev/null 2>&1 || die "'$1' is required but not installed. See DEPLOYMENT.md → Prerequisites."; }

# Read one key from the config. Handles: key: value / key: "value" / key: 'value' / key:
cfg() {
  python3 - "$CONFIG_FILE" "$1" <<'PY'
import re, sys
path, key = sys.argv[1], sys.argv[2]
for line in open(path, encoding="utf-8"):
    line = line.split("#", 1)[0].rstrip()
    m = re.match(rf"^\s*{re.escape(key)}\s*:\s*(.*)$", line)
    if m:
        value = m.group(1).strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        print(value)
        break
PY
}

is_true() { [[ "$(echo "${1:-}" | tr '[:upper:]' '[:lower:]')" =~ ^(true|yes|1)$ ]]; }

# ---- preflight ---------------------------------------------------------------------

[[ -f "$CONFIG_FILE" ]] || die "Config file '$CONFIG_FILE' not found. Run: cp config.yaml.sample config.yaml  and edit it."
need python3; need uv; need node; need npm; need aws
command -v cdk >/dev/null 2>&1 || info "cdk CLI not on PATH; using 'uv run cdk' (bundled)."

ACCOUNT="$(cfg account)"
REGION="$(cfg region)"
ENVIRONMENT="$(cfg environment)"; ENVIRONMENT="${ENVIRONMENT:-dev}"
PROFILE="$(cfg profile)"
PROJECT_NAME="$(cfg project_name)"; PROJECT_NAME="${PROJECT_NAME:-manifest-medex-data-quality}"
ENABLE_DASH="$(cfg enable_public_dashboard)"
DASH_ARN="$(cfg dashboard_principal_arn)"
DO_VALIDATE="$(cfg validate)"

[[ "$ACCOUNT" != "<account-number>" ]] || die "'account' in $CONFIG_FILE is still the placeholder value. Set it to your AWS account ID."
[[ "$ACCOUNT" =~ ^[0-9]{12}$ ]] || die "'account' must be a 12-digit AWS account ID (got '${ACCOUNT:-<empty>}')."
[[ "$REGION" != "<region>" ]] || die "'region' in $CONFIG_FILE is still the placeholder value. Set it to your AWS region (e.g. us-west-2)."
[[ "$REGION" =~ ^[a-z]{2}(-gov)?-[a-z]+-[0-9]$ ]] || die "'region' looks invalid (got '${REGION:-<empty>}')."

AWS_ARGS=(--region "$REGION")
PROFILE_ARGS=()
if [[ -n "$PROFILE" ]]; then
  AWS_ARGS+=(--profile "$PROFILE")
  PROFILE_ARGS=(--profile "$PROFILE")
fi

info "Checking AWS credentials"
CALLER_JSON="$(aws sts get-caller-identity "${AWS_ARGS[@]}" --output json 2>&1)" \
  || die "AWS credentials are not valid. Log in (e.g. 'aws sso login') and retry.
$CALLER_JSON"
CALLER_ACCOUNT="$(echo "$CALLER_JSON" | python3 -c 'import json,sys; print(json.load(sys.stdin)["Account"])')"
CALLER_ARN="$(echo "$CALLER_JSON" | python3 -c 'import json,sys; print(json.load(sys.stdin)["Arn"])')"
[[ "$CALLER_ACCOUNT" == "$ACCOUNT" ]] \
  || die "Credentials belong to account $CALLER_ACCOUNT but config says $ACCOUNT. Fix one of them."
info "Deploying as: $CALLER_ARN"

# ---- dashboards principal ----------------------------------------------------------

STACK_NAME="$PROJECT_NAME-$ENVIRONMENT"

CONTEXT_ARGS=(
  -c "environment=$ENVIRONMENT"
  -c "account=$ACCOUNT"
  -c "region=$REGION"
  -c "project_name=$PROJECT_NAME"
)

# Optional sizing and scaling overrides; unset keys keep the stack's production defaults.
for key in \
  hl7_task_cpu hl7_task_memory hl7_workers hl7_receive_batch_size hl7_min_tasks hl7_max_tasks hl7_backlog_target hl7_max_object_mb \
  ccda_task_cpu ccda_task_memory ccda_workers ccda_receive_batch_size ccda_min_tasks ccda_max_tasks ccda_backlog_target ccda_max_object_mb hl7_cpu_target ccda_cpu_target \
  work_hours_min_tasks work_hours_timezone aurora_min_acu aurora_max_acu \
  enable_intake intake_sender_ids intake_sender_id intake_source_cidrs intake_certificate_arn intake_max_request_mb \
  intake_task_cpu intake_task_memory intake_min_tasks intake_max_tasks intake_archive_retention_days \
  intake_parse_threads intake_store_threads; do
  value="$(cfg "$key")"
  if [[ -n "$value" ]]; then
    CONTEXT_ARGS+=(-c "$key=$value")
  fi
done

# Optional existing-VPC deployment: pass all four through when any is set; the stack
# validates completeness and rejects partial input with a clear message.
VPC_ID="$(cfg vpc_id)"; SUBNET_IDS="$(cfg subnet_ids)"
ROUTE_TABLE_IDS="$(cfg route_table_ids)"; AVAILABILITY_ZONES="$(cfg availability_zones)"
if [[ -n "$VPC_ID$SUBNET_IDS$ROUTE_TABLE_IDS$AVAILABILITY_ZONES" ]]; then
  info "Deploying into existing VPC $VPC_ID"
  CONTEXT_ARGS+=(
    -c "vpc_id=$VPC_ID"
    -c "subnet_ids=$SUBNET_IDS"
    -c "route_table_ids=$ROUTE_TABLE_IDS"
    -c "availability_zones=$AVAILABILITY_ZONES"
  )

  # Private DNS for interface endpoints (including OpenSearch Serverless) only works when
  # lookups go through the VPC's AmazonProvidedDNS. Custom DNS servers that do not forward
  # those names resolve the public address instead, and OpenSearch then rejects every write
  # with HTTP 401. Warn rather than fail: the customer may already forward the names.
  DHCP_ID="$(aws ec2 describe-vpcs "${AWS_ARGS[@]}" --vpc-ids "$VPC_ID" \
      --query 'Vpcs[0].DhcpOptionsId' --output text 2>/dev/null || true)"
  if [[ -n "$DHCP_ID" && "$DHCP_ID" != "None" && "$DHCP_ID" != "default" ]]; then
    DNS_SERVERS="$(aws ec2 describe-dhcp-options "${AWS_ARGS[@]}" --dhcp-options-ids "$DHCP_ID" \
        --query "DhcpOptions[0].DhcpConfigurations[?Key=='domain-name-servers'].Values[].Value" \
        --output text 2>/dev/null || true)"
    if [[ -n "$DNS_SERVERS" && "$DNS_SERVERS" != *AmazonProvidedDNS* ]]; then
      warn "VPC $VPC_ID uses custom DNS servers ($DNS_SERVERS) instead of AmazonProvidedDNS."
      warn "Private endpoint names (OpenSearch Serverless in particular) must be forwarded to the VPC resolver,"
      warn "or indexing fails with HTTP 401. See DEPLOYMENT.md -> 'DNS requirement for existing VPCs'."
    fi
  fi

  # Discover VPC endpoints that already exist for the services the stack needs. A second
  # interface endpoint for a service with private DNS cannot be created, so existing ones
  # are passed to the stack, which imports them instead of creating duplicates.
  info "Checking $VPC_ID for existing VPC endpoints"
  # Endpoints this stack created on an earlier deploy carry its CloudFormation stack-name
  # tag and must be skipped: reporting them as pre-existing would make the stack drop
  # them from its template, and CloudFormation would delete them.
  EXISTING_ENDPOINTS="$(aws ec2 describe-vpc-endpoints "${AWS_ARGS[@]}" \
      --filters "Name=vpc-id,Values=$VPC_ID" \
      --query 'VpcEndpoints[].{svc:ServiceName,type:VpcEndpointType,id:VpcEndpointId,sgs:Groups[].GroupId,stack:Tags[?Key==`aws:cloudformation:stack-name`].Value|[0]}' \
      --output json | REGION="$REGION" STACK_NAME="$STACK_NAME" python3 -c '
import json, os, sys
region = os.environ["REGION"]
stack_name = os.environ["STACK_NAME"]
prefix = "com.amazonaws." + region + "."
wanted = {
    prefix + name: name
    for name in ("s3", "dynamodb", "rds-data", "sqs", "lambda", "ecr.api", "ecr.dkr", "logs", "secretsmanager")
}
entries = []
for ep in json.load(sys.stdin):
    key = wanted.get(ep["svc"])
    if key is None or ep.get("stack") == stack_name:
        continue
    if key in ("s3", "dynamodb"):
        # The stack only ever imports gateway endpoints for these services. An interface
        # endpoint for the same service (common for S3) coexists with the gateway one and
        # is ignored rather than reported as a second, invalid entry.
        if ep["type"] == "Gateway" and key not in entries:
            entries.append(key)
        continue
    if ep["type"] == "Gateway":
        continue
    sgs = ep.get("sgs") or []
    if not sgs:
        sys.stderr.write("warning: existing " + key + " endpoint " + ep["id"] + " has no security group; cannot import it\n")
        continue
    entries.append(key + "=" + ep["id"] + ":" + sgs[0])
print(",".join(entries))
')"
  MANUAL_ENDPOINTS="$(cfg existing_endpoints)"
  if [[ -n "$MANUAL_ENDPOINTS" ]]; then
    info "Using existing_endpoints from config (overrides detection): $MANUAL_ENDPOINTS"
    EXISTING_ENDPOINTS="$MANUAL_ENDPOINTS"
  fi
  if [[ -n "$EXISTING_ENDPOINTS" ]]; then
    info "Reusing existing endpoints: $EXISTING_ENDPOINTS"
    CONTEXT_ARGS+=(-c "existing_endpoints=$EXISTING_ENDPOINTS")
  else
    info "No existing endpoints for required services; the stack will create all of them"
  fi
else
  info "No vpc_id configured; the stack will create its own isolated VPC"
fi

if is_true "$ENABLE_DASH"; then
  if [[ -z "$DASH_ARN" ]]; then
    info "Resolving the Dashboards role from current credentials"
    if [[ "$CALLER_ARN" =~ :assumed-role/([^/]+)/ ]]; then
      ROLE_NAME="${BASH_REMATCH[1]}"
      DASH_ARN="$(aws iam get-role --role-name "$ROLE_NAME" --query 'Role.Arn' --output text ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"})" \
        || die "Could not look up role '$ROLE_NAME'. Set dashboard_principal_arn explicitly in $CONFIG_FILE."
    else
      die "Current credentials are not an assumed role ($CALLER_ARN). Dashboards access requires a role: set dashboard_principal_arn in $CONFIG_FILE to the role you will browse with."
    fi
  fi
  [[ "$DASH_ARN" =~ ^arn:aws[a-z-]*:iam::${ACCOUNT}:role/ ]] \
    || die "dashboard_principal_arn must be an IAM role in account $ACCOUNT (got '$DASH_ARN')."
  info "Dashboards will be enabled for: $DASH_ARN"
  CONTEXT_ARGS+=(-c enable_public_dashboard=true -c "dashboard_principal_arn=$DASH_ARN")
else
  info "Dashboards browser access disabled (enable_public_dashboard is not true)."
fi

# ---- dependencies, validation, bootstrap -------------------------------------------

info "Installing dependencies"
uv sync --all-groups --frozen
( cd web && npm ci --silent )

# The CDK stack embeds the built frontend, so tests and synthesis both need web/dist.
info "Building frontend"
make web-build

if is_true "$DO_VALIDATE"; then
  info "Running validation (lint, types, tests, synth)"
  make validate
else
  warn "validate is false in $CONFIG_FILE: lint, type checks, unit tests, and cdk-nag are SKIPPED."
  warn "Use this only for a re-deploy of already-validated code; keep validate: true otherwise."
  info "Building frontend and synthesizing only"
  make synth
fi

# ---- worker image (AWS CodeBuild) --------------------------------------------------

# The ECS ingestion services run one container image built from src/ and worker/. A small
# companion stack holds the ECR repository and an ARM64 CodeBuild project; the source bundle
# is content-hashed so an unchanged image is reused instead of rebuilt.
BUILD_STACK="$STACK_NAME-worker-build"
info "Ensuring worker image build resources ($BUILD_STACK)"
aws cloudformation deploy "${AWS_ARGS[@]}" --stack-name "$BUILD_STACK" \
  --template-file infra/worker-image-build.yaml --capabilities CAPABILITY_IAM \
  --parameter-overrides "StackPrefix=$STACK_NAME" --no-fail-on-empty-changeset >/dev/null \
  || die "Could not create or update $BUILD_STACK. See CloudFormation events for details."
build_output() {
  aws cloudformation describe-stacks "${AWS_ARGS[@]}" --stack-name "$BUILD_STACK" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue | [0]" --output text
}
WORKER_REPOSITORY="$(build_output RepositoryName)"
WORKER_SOURCE_BUCKET="$(build_output SourceBucketName)"
WORKER_BUILD_PROJECT="$(build_output BuildProjectName)"

WORKER_BUNDLE="$(mktemp -d)/worker-source.zip"
WORKER_IMAGE_TAG="$(python3 - "$WORKER_BUNDLE" <<'PY'
import hashlib, sys, zipfile
from pathlib import Path

bundle = sys.argv[1]
files = [Path("lambda-requirements.txt")]
for root in ("src", "worker", "intake"):
    for path in sorted(Path(root).rglob("*")):
        if not path.is_file() or "__pycache__" in path.parts or path.suffix == ".pyc":
            continue
        if path.as_posix() in ("src/stack.py", "src/config.py"):
            continue
        files.append(path)
digest = hashlib.sha256()
with zipfile.ZipFile(bundle, "w", zipfile.ZIP_DEFLATED) as archive:
    for path in files:
        data = path.read_bytes()
        digest.update(path.as_posix().encode() + b"\0" + data)
        info = zipfile.ZipInfo(path.as_posix(), date_time=(2026, 1, 1, 0, 0, 0))
        info.external_attr = 0o644 << 16  # readable files regardless of local umask
        archive.writestr(info, data, zipfile.ZIP_DEFLATED)
print("src-" + digest.hexdigest()[:20])
PY
)"

if aws ecr describe-images "${AWS_ARGS[@]}" --repository-name "$WORKER_REPOSITORY" \
    --image-ids "imageTag=$WORKER_IMAGE_TAG" >/dev/null 2>&1; then
  info "Worker image $WORKER_IMAGE_TAG already built; reusing it"
else
  info "Building worker image $WORKER_IMAGE_TAG in CodeBuild (a few minutes)"
  aws s3 cp "${AWS_ARGS[@]}" "$WORKER_BUNDLE" "s3://$WORKER_SOURCE_BUCKET/worker-source.zip" --only-show-errors
  BUILD_ID="$(aws codebuild start-build "${AWS_ARGS[@]}" --project-name "$WORKER_BUILD_PROJECT" \
    --environment-variables-override "name=IMAGE_TAG,value=$WORKER_IMAGE_TAG,type=PLAINTEXT" \
    --query 'build.id' --output text)"
  while :; do
    BUILD_STATUS="$(aws codebuild batch-get-builds "${AWS_ARGS[@]}" --ids "$BUILD_ID" \
      --query 'builds[0].buildStatus' --output text)"
    [[ "$BUILD_STATUS" == "IN_PROGRESS" ]] || break
    sleep 15
  done
  [[ "$BUILD_STATUS" == "SUCCEEDED" ]] \
    || die "Worker image build $BUILD_ID finished with status $BUILD_STATUS. See CodeBuild logs in log group /aws/codebuild/$WORKER_BUILD_PROJECT."
fi
WORKER_IMAGE_DIGEST="$(aws ecr describe-images "${AWS_ARGS[@]}" --repository-name "$WORKER_REPOSITORY" \
  --image-ids "imageTag=$WORKER_IMAGE_TAG" --query 'imageDetails[0].imageDigest' --output text)"
[[ "$WORKER_IMAGE_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]] || die "Could not resolve the worker image digest."
info "Worker image: $WORKER_REPOSITORY@$WORKER_IMAGE_DIGEST"
CONTEXT_ARGS+=(-c "worker_image_digest=$WORKER_IMAGE_DIGEST")

# CDK bootstrap creates a CloudFormation stack named CDKToolkit; its presence tells us
# whether this account/region is ready, so the user never has to know or decide.
if aws cloudformation describe-stacks --stack-name CDKToolkit "${AWS_ARGS[@]}" >/dev/null 2>&1; then
  info "CDK already bootstrapped in $ACCOUNT/$REGION"
else
  info "Bootstrapping CDK in $ACCOUNT/$REGION (first deployment to this account/region)"
  uv run cdk bootstrap "aws://$ACCOUNT/$REGION" "${CONTEXT_ARGS[@]}" ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"}
fi

# ---- deploy ------------------------------------------------------------------------

if [[ "$MODE" == "diff" ]]; then
  info "Previewing changes (no deployment)"
  uv run cdk diff "${CONTEXT_ARGS[@]}" ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"}
  exit 0
fi

info "Deploying stack ${PROJECT_NAME}-${ENVIRONMENT}"
uv run cdk deploy --require-approval never "${CONTEXT_ARGS[@]}" ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"} \
  --outputs-file cdk-outputs.json

# ---- summary -----------------------------------------------------------------------

DASH_URL=""
if is_true "$ENABLE_DASH"; then
  COLLECTION="$(python3 -c 'import json; o=next(iter(json.load(open("cdk-outputs.json")).values()),{}); print(o.get("OpenSearchCollectionName",""))')"
  if [[ -n "$COLLECTION" ]]; then
    DASH_URL="$(aws opensearchserverless batch-get-collection --names "$COLLECTION" "${AWS_ARGS[@]}" \
      --query 'collectionDetails[0].dashboardEndpoint' --output text 2>/dev/null || true)"
    [[ "$DASH_URL" == "None" ]] && DASH_URL=""
  fi
fi

# Substitute real stack outputs into the next-steps commands so they are copy-pasteable.
DASH_URL="$DASH_URL" REGION="$REGION" python3 - <<'PYEOF'
import json, os

outputs = next(iter(json.load(open("cdk-outputs.json")).values()), {})
frontend = outputs.get("FrontendDistributionDomainName", "<FrontendDistributionDomainName>")
pool = outputs.get("UserPoolId", "<UserPoolId>")
raw = outputs.get("RawBucketName", "<RawBucketName>")
dash = os.environ.get("DASH_URL") or ""
region = os.environ.get("REGION", "")

print()
print("Deployment complete.")
print()
print(f"  Explorer URL        https://{frontend}")
print(f"  Cognito user pool   {pool}")
print(f"  Raw bucket          {raw}")
if dash:
    print(f"  Dashboards URL      {dash}")
print()
print("Next steps (full walkthrough: DEPLOYMENT.md)")
print()
print("1. Create the first user (self-signup is disabled). Set EMAIL and PASSWORD once, then run:")
print()
print("   EMAIL='you@example.com'")
print("   PASSWORD='ChangeMe-14chars!'")
print()
print(f"   aws cognito-idp admin-create-user --region {region} \\")
print(f"     --user-pool-id {pool} \\")
print('     --username "$EMAIL" \\')
print('     --user-attributes Name=email,Value="$EMAIL" Name=email_verified,Value=true \\')
print("     --message-action SUPPRESS")
print()
print(f"   aws cognito-idp admin-set-user-password --region {region} \\")
print(f"     --user-pool-id {pool} \\")
print('     --username "$EMAIL" --password "$PASSWORD" --permanent')
print()
print("   Password policy: 14+ characters, upper and lower case, a number, and a symbol.")
print()
print(f"2. Open https://{frontend} and sign in.")
print()
print("3. Upload a test file:")
print()
print(f"   aws s3 cp sample.hl7 s3://{raw}/incoming/hl7/sample.hl7")
print(f"   aws s3 cp sample.xml s3://{raw}/incoming/ccda/participant=FACILITY_UID/sample.xml")
print()
if dash:
    print(f"4. Open Dashboards at {dash}")
    print("   Create index patterns hl7-messages-v1 and ccda-documents-v1 (time field: ingestTime).")
    print()
print("Bulk-load layout and verification: DEPLOYMENT.md -> Reference.")
PYEOF
