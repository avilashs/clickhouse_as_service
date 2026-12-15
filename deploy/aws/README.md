# AWS object storage for a cell (ADR-0009)

The control plane gives each `object` cluster an S3 bucket `<BUCKET_PREFIX><cluster id>` and an IAM user
`/basalt/basalt-<cluster id>` whose inline policy reaches that bucket only. The servers use that user's key.

1. Replace `ACCOUNT_ID` and `BUCKET_PREFIX` in both policies. S3 bucket names are global across all AWS
   accounts: choose a prefix of your own (for example `acme-prod-basalt-`).
2. Create the boundary as a customer-managed policy named `basalt-cluster-boundary` from
   `cluster-boundary-policy.json`. Every user the control plane creates carries it, so no cluster key can
   ever do more than object access in the platform's buckets, even if a wrong inline policy were attached.
3. Attach `control-plane-policy.json` to the control plane's identity (IRSA or EKS Pod Identity role, or an
   instance role). It can create users only under `/basalt/` and only with that boundary, and manage
   buckets only with the prefix. The one exception is `iam:GetUser` on every user (read-only): when a
   policy limits users by path, a lookup of a user that does not exist yet may be evaluated without the
   path and come back AccessDenied instead of NoSuchEntity. The provisioner then refuses any user that
   exists outside `/basalt/`.

   These two policies follow the calls the provisioner makes; they have not yet been checked against a
   real AWS account.
4. Configure the API and worker:

   ```
   BASALT_OBJECT_PROVISIONER=aws
   BASALT_OBJECT_REGION=ap-south-1
   BASALT_OBJECT_BUCKET_PREFIX=acme-prod-basalt-
   BASALT_OBJECT_AWS_PERMISSIONS_BOUNDARY=arn:aws:iam::ACCOUNT_ID:policy/basalt-cluster-boundary
   BASALT_OBJECT_EGRESS_CIDRS=<the region's S3 ranges, comma-separated>
   ```

   The endpoint defaults to `https://s3.<region>.amazonaws.com`, addressed virtual-hosted style
   (`https://<bucket>.s3.<region>.amazonaws.com/`). `BASALT_OBJECT_EGRESS_CIDRS` is required: server pods may
   reach nothing outside the cluster unless the NetworkPolicy names it, and S3 has no in-cluster Service.
   Take the `S3` ranges of the region from https://ip-ranges.amazonaws.com/ip-ranges.json, or use a
   gateway VPC endpoint and the ranges of its prefix list. Those ranges are shared by every S3 customer:
   the network rule limits where data can go, the key limits which bucket.

What each bucket gets: Block Public Access (all four settings), ACLs disabled (BucketOwnerEnforced), SSE-S3
default encryption, a bucket policy that refuses requests without TLS, a lifecycle rule that aborts multipart
uploads left unfinished for a day, and the tags `basalt:cluster` and `basalt:managed-by` (cost allocation).
Deleting the cluster deletes every object (and version), every unfinished upload, the bucket, the key, the
policy and the user.

Keys are rotated (ADR-0009): every `BASALT_OBJECT_KEY_ROTATION_INTERVAL` (default 30 days) and on demand, by
adding a second key, restarting the replicas onto it, then deleting the old one; `control-plane-policy.json`
already allows those calls.

Not built: SSE-KMS, and IAM roles for the servers
instead of keys (ClickHouse's S3 disk can use web-identity credentials on EKS; that would remove the
long-lived key but ties a cluster to one IAM role per pod identity).
