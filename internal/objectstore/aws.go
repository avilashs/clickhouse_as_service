package objectstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awscreds "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
)

// ---------------------------------------------------------------- AWS S3 (S3 and IAM APIs)

// AWS provisions, for each cluster, an S3 bucket and an IAM user whose only permission is that
// bucket (ADR-0009). ClickHouse's S3 disk needs long-lived keys (it cannot refresh a session), so
// the user has one access key; the control plane stores it and hands it to the servers.
//
// The bucket: Block Public Access on, ACLs disabled (BucketOwnerEnforced), SSE-S3 encryption, a
// policy that refuses requests without TLS, a lifecycle rule that aborts multipart uploads left
// unfinished for a day, and tags naming the cluster (cost attribution). Every bucket call carries
// the expected owner, so the control plane never acts on a bucket of the same name in another
// account, and the user's policy allows the bucket only in this account (s3:ResourceAccount).
type AWS struct {
	Region       string
	BucketPrefix string // see BucketName
	// IAMPath holds the per-cluster users (default /basalt/). The control plane's own IAM policy
	// can then be limited to users under this path (deploy/aws/control-plane-policy.json).
	IAMPath string
	// PermissionsBoundary, when set, is attached to every user it creates: the most any key it
	// hands out can ever do, whatever policy a mistake attaches later.
	PermissionsBoundary string

	S3  S3API
	IAM IAMAPI
	STS STSAPI
	// NewS3 builds an S3 client for the given credentials; Ensure uses it to wait until a new key
	// works (IAM is eventually consistent, and a server whose key does not work yet fails its
	// disk access check at startup).
	NewS3     func(Credentials) S3API
	KeyWait   time.Duration // how long to wait for a new key to work (default 2 minutes)
	KeyPoll   time.Duration // default 2 seconds
	accountID string        // filled by identity()
	partition string
}

// S3API, IAMAPI and STSAPI are the calls the provisioner makes (the SDK clients satisfy them).
type S3API interface {
	CreateBucket(context.Context, *s3.CreateBucketInput, ...func(*s3.Options)) (*s3.CreateBucketOutput, error)
	HeadBucket(context.Context, *s3.HeadBucketInput, ...func(*s3.Options)) (*s3.HeadBucketOutput, error)
	PutPublicAccessBlock(context.Context, *s3.PutPublicAccessBlockInput, ...func(*s3.Options)) (*s3.PutPublicAccessBlockOutput, error)
	PutBucketOwnershipControls(context.Context, *s3.PutBucketOwnershipControlsInput, ...func(*s3.Options)) (*s3.PutBucketOwnershipControlsOutput, error)
	PutBucketEncryption(context.Context, *s3.PutBucketEncryptionInput, ...func(*s3.Options)) (*s3.PutBucketEncryptionOutput, error)
	PutBucketPolicy(context.Context, *s3.PutBucketPolicyInput, ...func(*s3.Options)) (*s3.PutBucketPolicyOutput, error)
	PutBucketLifecycleConfiguration(context.Context, *s3.PutBucketLifecycleConfigurationInput, ...func(*s3.Options)) (*s3.PutBucketLifecycleConfigurationOutput, error)
	PutBucketTagging(context.Context, *s3.PutBucketTaggingInput, ...func(*s3.Options)) (*s3.PutBucketTaggingOutput, error)
	ListObjectVersions(context.Context, *s3.ListObjectVersionsInput, ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error)
	DeleteObjects(context.Context, *s3.DeleteObjectsInput, ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
	ListMultipartUploads(context.Context, *s3.ListMultipartUploadsInput, ...func(*s3.Options)) (*s3.ListMultipartUploadsOutput, error)
	AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
	DeleteBucket(context.Context, *s3.DeleteBucketInput, ...func(*s3.Options)) (*s3.DeleteBucketOutput, error)
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error)
}

type IAMAPI interface {
	GetUser(context.Context, *iam.GetUserInput, ...func(*iam.Options)) (*iam.GetUserOutput, error)
	CreateUser(context.Context, *iam.CreateUserInput, ...func(*iam.Options)) (*iam.CreateUserOutput, error)
	PutUserPolicy(context.Context, *iam.PutUserPolicyInput, ...func(*iam.Options)) (*iam.PutUserPolicyOutput, error)
	DeleteUserPolicy(context.Context, *iam.DeleteUserPolicyInput, ...func(*iam.Options)) (*iam.DeleteUserPolicyOutput, error)
	ListAccessKeys(context.Context, *iam.ListAccessKeysInput, ...func(*iam.Options)) (*iam.ListAccessKeysOutput, error)
	CreateAccessKey(context.Context, *iam.CreateAccessKeyInput, ...func(*iam.Options)) (*iam.CreateAccessKeyOutput, error)
	DeleteAccessKey(context.Context, *iam.DeleteAccessKeyInput, ...func(*iam.Options)) (*iam.DeleteAccessKeyOutput, error)
	DeleteUser(context.Context, *iam.DeleteUserInput, ...func(*iam.Options)) (*iam.DeleteUserOutput, error)
}

type STSAPI interface {
	GetCallerIdentity(context.Context, *sts.GetCallerIdentityInput, ...func(*sts.Options)) (*sts.GetCallerIdentityOutput, error)
}

// userPolicyName is the inline policy that gives a cluster's user its bucket.
const userPolicyName = "basalt-cluster-bucket"

// keyCheckObject is written and deleted with a new key to prove it works.
const keyCheckObject = ".basalt-key-check"

// NewAWS builds the provisioner with the SDK's default credential chain (environment, shared
// config, IRSA or EKS Pod Identity, instance role). apiEndpoint overrides the AWS endpoints for
// all three services; it is for tests against an AWS emulator and is empty in production.
func NewAWS(ctx context.Context, region, bucketPrefix, iamPath, boundary, apiEndpoint string) (*AWS, error) {
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, err
	}
	s3opts := func(o *s3.Options) {
		if apiEndpoint != "" {
			o.BaseEndpoint = aws.String(apiEndpoint)
			o.UsePathStyle = true
		}
	}
	a := &AWS{
		Region: region, BucketPrefix: bucketPrefix, IAMPath: iamPath, PermissionsBoundary: boundary,
		S3: s3.NewFromConfig(cfg, s3opts),
		IAM: iam.NewFromConfig(cfg, func(o *iam.Options) {
			if apiEndpoint != "" {
				o.BaseEndpoint = aws.String(apiEndpoint)
			}
		}),
		STS: sts.NewFromConfig(cfg, func(o *sts.Options) {
			if apiEndpoint != "" {
				o.BaseEndpoint = aws.String(apiEndpoint)
			}
		}),
	}
	a.NewS3 = func(c Credentials) S3API {
		kc := cfg.Copy()
		kc.Credentials = aws.NewCredentialsCache(awscreds.NewStaticCredentialsProvider(c.AccessKey, c.SecretKey, ""))
		return s3.NewFromConfig(kc, s3opts)
	}
	return a, nil
}

func (a *AWS) path() string {
	if a.IAMPath == "" {
		return "/basalt/"
	}
	return a.IAMPath
}

// identity reads the control plane's own account and partition (aws, aws-cn, aws-us-gov) once.
func (a *AWS) identity(ctx context.Context) (string, string, error) {
	if a.accountID != "" {
		return a.accountID, a.partition, nil
	}
	out, err := a.STS.GetCallerIdentity(ctx, &sts.GetCallerIdentityInput{})
	if err != nil {
		return "", "", fmt.Errorf("aws caller identity: %w", err)
	}
	parts := strings.Split(aws.ToString(out.Arn), ":")
	if len(parts) < 2 || aws.ToString(out.Account) == "" {
		return "", "", fmt.Errorf("aws caller identity: unexpected ARN %q", aws.ToString(out.Arn))
	}
	a.accountID, a.partition = aws.ToString(out.Account), parts[1]
	return a.accountID, a.partition, nil
}

func apiCode(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

// bucketPolicy refuses every request to the bucket that does not use TLS.
func bucketPolicy(partition, bucket string) string {
	b, _ := json.Marshal(map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{map[string]any{
			"Sid": "DenyInsecureTransport", "Effect": "Deny", "Principal": "*", "Action": "s3:*",
			"Resource":  []string{arn(partition, bucket), arn(partition, bucket) + "/*"},
			"Condition": map[string]any{"Bool": map[string]string{"aws:SecureTransport": "false"}},
		}},
	})
	return string(b)
}

// userPolicy is the whole of what a cluster's key may do: read, write and delete objects in its
// own bucket, in this account. It has no s3:* wildcard and no bucket-level configuration rights,
// so the key cannot change the bucket's policy, encryption, public access block or lifecycle.
func userPolicy(partition, bucket, account string) string {
	inAccount := map[string]any{"StringEquals": map[string]string{"s3:ResourceAccount": account}}
	b, _ := json.Marshal(map[string]any{
		"Version": "2012-10-17",
		"Statement": []any{
			map[string]any{
				"Sid": "ListTheBucket", "Effect": "Allow",
				"Action":    []string{"s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"},
				"Resource":  arn(partition, bucket),
				"Condition": inAccount,
			},
			map[string]any{
				"Sid": "ObjectsInTheBucket", "Effect": "Allow",
				"Action":    []string{"s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"},
				"Resource":  arn(partition, bucket) + "/*",
				"Condition": inAccount,
			},
		},
	})
	return string(b)
}

func arn(partition, bucket string) string { return "arn:" + partition + ":s3:::" + bucket }

func clusterTags(clusterID string) (s3t []s3types.Tag, iamt []iamtypes.Tag) {
	for _, kv := range [][2]string{{"basalt:cluster", clusterID}, {"basalt:managed-by", "basalt"}} {
		s3t = append(s3t, s3types.Tag{Key: aws.String(kv[0]), Value: aws.String(kv[1])})
		iamt = append(iamt, iamtypes.Tag{Key: aws.String(kv[0]), Value: aws.String(kv[1])})
	}
	return
}

// Ensure creates (or finds) the bucket and the user, sets both up, and returns a new access key.
// It replaces any key the user already has: the caller calls it only when it holds no complete
// credentials for the cluster, so an earlier key is one whose secret was never stored.
func (a *AWS) Ensure(ctx context.Context, clusterID string) (Credentials, error) {
	account, partition, err := a.identity(ctx)
	if err != nil {
		return Credentials{}, err
	}
	bucket := BucketName(a.BucketPrefix, clusterID)
	owner := aws.String(account)
	in := &s3.CreateBucketInput{Bucket: aws.String(bucket), ObjectOwnership: s3types.ObjectOwnershipBucketOwnerEnforced}
	if a.Region != "us-east-1" {
		in.CreateBucketConfiguration = &s3types.CreateBucketConfiguration{LocationConstraint: s3types.BucketLocationConstraint(a.Region)}
	}
	if _, err := a.S3.CreateBucket(ctx, in); err != nil {
		switch apiCode(err) {
		case "BucketAlreadyOwnedByYou":
		case "BucketAlreadyExists":
			return Credentials{}, Permanent(fmt.Errorf("bucket name %s belongs to another AWS account; set a different BASALT_OBJECT_BUCKET_PREFIX", bucket))
		default:
			return Credentials{}, fmt.Errorf("create bucket %s: %w", bucket, err)
		}
	}
	// it exists and it is ours (a bucket of another account fails here with 403)
	if _, err := a.S3.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner}); err != nil {
		return Credentials{}, fmt.Errorf("bucket %s: %w", bucket, err)
	}
	s3tags, iamtags := clusterTags(clusterID)
	steps := []struct {
		what string
		do   func() error
	}{
		{"block public access", func() error {
			_, err := a.S3.PutPublicAccessBlock(ctx, &s3.PutPublicAccessBlockInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner,
				PublicAccessBlockConfiguration: &s3types.PublicAccessBlockConfiguration{
					BlockPublicAcls: aws.Bool(true), IgnorePublicAcls: aws.Bool(true), BlockPublicPolicy: aws.Bool(true), RestrictPublicBuckets: aws.Bool(true)}})
			return err
		}},
		{"disable ACLs", func() error {
			_, err := a.S3.PutBucketOwnershipControls(ctx, &s3.PutBucketOwnershipControlsInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner,
				OwnershipControls: &s3types.OwnershipControls{Rules: []s3types.OwnershipControlsRule{{ObjectOwnership: s3types.ObjectOwnershipBucketOwnerEnforced}}}})
			return err
		}},
		{"default encryption", func() error {
			_, err := a.S3.PutBucketEncryption(ctx, &s3.PutBucketEncryptionInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner,
				ServerSideEncryptionConfiguration: &s3types.ServerSideEncryptionConfiguration{Rules: []s3types.ServerSideEncryptionRule{{
					ApplyServerSideEncryptionByDefault: &s3types.ServerSideEncryptionByDefault{SSEAlgorithm: s3types.ServerSideEncryptionAes256}}}}})
			return err
		}},
		{"TLS-only policy", func() error {
			_, err := a.S3.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner, Policy: aws.String(bucketPolicy(partition, bucket))})
			return err
		}},
		{"lifecycle", func() error {
			_, err := a.S3.PutBucketLifecycleConfiguration(ctx, &s3.PutBucketLifecycleConfigurationInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner,
				LifecycleConfiguration: &s3types.BucketLifecycleConfiguration{Rules: []s3types.LifecycleRule{{
					ID: aws.String("abort-incomplete-multipart-uploads"), Status: s3types.ExpirationStatusEnabled,
					Filter:                         &s3types.LifecycleRuleFilter{Prefix: aws.String("")},
					AbortIncompleteMultipartUpload: &s3types.AbortIncompleteMultipartUpload{DaysAfterInitiation: aws.Int32(1)},
				}}}})
			return err
		}},
		{"tags", func() error {
			_, err := a.S3.PutBucketTagging(ctx, &s3.PutBucketTaggingInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner, Tagging: &s3types.Tagging{TagSet: s3tags}})
			return err
		}},
	}
	for _, s := range steps {
		if err := s.do(); err != nil {
			return Credentials{}, fmt.Errorf("bucket %s: %s: %w", bucket, s.what, err)
		}
	}

	user := keyName(clusterID)
	if err := a.ensureUser(ctx, user, iamtags); err != nil {
		return Credentials{}, err
	}
	if _, err := a.IAM.PutUserPolicy(ctx, &iam.PutUserPolicyInput{UserName: aws.String(user), PolicyName: aws.String(userPolicyName),
		PolicyDocument: aws.String(userPolicy(partition, bucket, account))}); err != nil {
		return Credentials{}, fmt.Errorf("user %s policy: %w", user, err)
	}
	if err := a.deleteKeys(ctx, user); err != nil {
		return Credentials{}, err
	}
	k, err := a.IAM.CreateAccessKey(ctx, &iam.CreateAccessKeyInput{UserName: aws.String(user)})
	if err != nil {
		return Credentials{}, fmt.Errorf("user %s access key: %w", user, err)
	}
	cr := Credentials{AccessKey: aws.ToString(k.AccessKey.AccessKeyId), SecretKey: aws.ToString(k.AccessKey.SecretAccessKey)}
	if cr.AccessKey == "" || cr.SecretKey == "" {
		return Credentials{}, fmt.Errorf("aws returned no access key for %s", user)
	}
	if err := a.waitForKey(ctx, cr, bucket); err != nil {
		return Credentials{}, err
	}
	return cr, nil
}

func (a *AWS) ensureUser(ctx context.Context, user string, tags []iamtypes.Tag) error {
	got, err := a.IAM.GetUser(ctx, &iam.GetUserInput{UserName: aws.String(user)})
	if err == nil {
		// never adopt a user the platform did not create
		if p := aws.ToString(got.User.Path); p != a.path() {
			return Permanent(fmt.Errorf("IAM user %s exists outside %s (path %s); refusing to use it", user, a.path(), p))
		}
		return nil
	}
	if apiCode(err) != "NoSuchEntity" {
		return fmt.Errorf("user %s: %w", user, err)
	}
	in := &iam.CreateUserInput{UserName: aws.String(user), Path: aws.String(a.path()), Tags: tags}
	if a.PermissionsBoundary != "" {
		in.PermissionsBoundary = aws.String(a.PermissionsBoundary)
	}
	if _, err := a.IAM.CreateUser(ctx, in); err != nil && apiCode(err) != "EntityAlreadyExists" {
		return fmt.Errorf("create user %s: %w", user, err)
	}
	return nil
}

func (a *AWS) deleteKeys(ctx context.Context, user string) error {
	keys, err := a.IAM.ListAccessKeys(ctx, &iam.ListAccessKeysInput{UserName: aws.String(user)})
	if err != nil {
		if apiCode(err) == "NoSuchEntity" {
			return nil
		}
		return fmt.Errorf("user %s keys: %w", user, err)
	}
	for _, k := range keys.AccessKeyMetadata {
		if _, err := a.IAM.DeleteAccessKey(ctx, &iam.DeleteAccessKeyInput{UserName: aws.String(user), AccessKeyId: k.AccessKeyId}); err != nil && apiCode(err) != "NoSuchEntity" {
			return fmt.Errorf("user %s: delete key %s: %w", user, aws.ToString(k.AccessKeyId), err)
		}
	}
	return nil
}

// waitForKey writes and deletes one object with the new key until that works. IAM takes seconds
// to make a new key usable; returning before then would start servers whose disk check fails.
func (a *AWS) waitForKey(ctx context.Context, cr Credentials, bucket string) error {
	if a.NewS3 == nil {
		return nil
	}
	wait, poll := a.KeyWait, a.KeyPoll
	if wait == 0 {
		wait = 2 * time.Minute
	}
	if poll == 0 {
		poll = 2 * time.Second
	}
	c := a.NewS3(cr)
	deadline := time.Now().Add(wait)
	var last error
	for {
		_, last = c.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(keyCheckObject), Body: strings.NewReader("ok")})
		if last == nil {
			_, last = c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(keyCheckObject)})
			if last == nil {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the new key for bucket %s did not work within %s: %w", bucket, wait, last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
	}
}

// Delete removes every object (and every version, should versioning ever be on), every unfinished
// upload, the bucket, the user's keys, its policy and the user.
func (a *AWS) Delete(ctx context.Context, clusterID string) error {
	account, _, err := a.identity(ctx)
	if err != nil {
		return err
	}
	bucket := BucketName(a.BucketPrefix, clusterID)
	owner := aws.String(account)
	_, err = a.S3.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner})
	switch {
	case err == nil:
		if err := a.emptyBucket(ctx, bucket, owner); err != nil {
			return err
		}
		if _, err := a.S3.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner}); err != nil && apiCode(err) != "NoSuchBucket" {
			return fmt.Errorf("delete bucket %s: %w", bucket, err)
		}
	case apiCode(err) == "NotFound" || apiCode(err) == "NoSuchBucket":
	default:
		return fmt.Errorf("bucket %s: %w", bucket, err)
	}

	user := keyName(clusterID)
	got, err := a.IAM.GetUser(ctx, &iam.GetUserInput{UserName: aws.String(user)})
	if apiCode(err) == "NoSuchEntity" {
		return nil
	}
	if err != nil {
		return fmt.Errorf("user %s: %w", user, err)
	}
	if p := aws.ToString(got.User.Path); p != a.path() {
		return Permanent(fmt.Errorf("IAM user %s is outside %s (path %s); not deleting it", user, a.path(), p))
	}
	if err := a.deleteKeys(ctx, user); err != nil {
		return err
	}
	if _, err := a.IAM.DeleteUserPolicy(ctx, &iam.DeleteUserPolicyInput{UserName: aws.String(user), PolicyName: aws.String(userPolicyName)}); err != nil && apiCode(err) != "NoSuchEntity" {
		return fmt.Errorf("user %s policy: %w", user, err)
	}
	if _, err := a.IAM.DeleteUser(ctx, &iam.DeleteUserInput{UserName: aws.String(user)}); err != nil && apiCode(err) != "NoSuchEntity" {
		return fmt.Errorf("delete user %s: %w", user, err)
	}
	return nil
}

func (a *AWS) emptyBucket(ctx context.Context, bucket string, owner *string) error {
	// Everything listed is deleted, so each pass lists from the start again instead of following a
	// marker past keys that no longer exist (an AWS emulator skipped objects that way). A pass that
	// deletes nothing new while objects remain stops the loop.
	in := &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner}
	var lastFirst string
	for {
		page, err := a.S3.ListObjectVersions(ctx, in)
		if err != nil {
			return fmt.Errorf("list %s: %w", bucket, err)
		}
		var ids []s3types.ObjectIdentifier
		for _, v := range page.Versions {
			ids = append(ids, s3types.ObjectIdentifier{Key: v.Key, VersionId: v.VersionId})
		}
		for _, m := range page.DeleteMarkers {
			ids = append(ids, s3types.ObjectIdentifier{Key: m.Key, VersionId: m.VersionId})
		}
		if len(ids) == 0 {
			break
		}
		first := aws.ToString(ids[0].Key) + "\x00" + aws.ToString(ids[0].VersionId)
		if first == lastFirst {
			return fmt.Errorf("delete objects in %s: %s is still listed after it was deleted", bucket, aws.ToString(ids[0].Key))
		}
		lastFirst = first
		for len(ids) > 0 {
			n := min(len(ids), 1000)
			out, err := a.S3.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner,
				Delete: &s3types.Delete{Objects: ids[:n], Quiet: aws.Bool(true)}})
			if err != nil {
				return fmt.Errorf("delete objects in %s: %w", bucket, err)
			}
			if len(out.Errors) > 0 {
				e := out.Errors[0]
				return fmt.Errorf("delete objects in %s: %d failed (%s: %s)", bucket, len(out.Errors), aws.ToString(e.Key), aws.ToString(e.Message))
			}
			ids = ids[n:]
		}
	}
	up := &s3.ListMultipartUploadsInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner}
	for {
		page, err := a.S3.ListMultipartUploads(ctx, up)
		if err != nil {
			return fmt.Errorf("list uploads in %s: %w", bucket, err)
		}
		for _, u := range page.Uploads {
			if _, err := a.S3.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: aws.String(bucket), ExpectedBucketOwner: owner,
				Key: u.Key, UploadId: u.UploadId}); err != nil && apiCode(err) != "NoSuchUpload" {
				return fmt.Errorf("abort upload in %s: %w", bucket, err)
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil
		}
		up.KeyMarker, up.UploadIdMarker = page.NextKeyMarker, page.NextUploadIdMarker
	}
}

// Rotate creates a second access key for the cluster's user, after deleting any key other than
// current (left by a rotation that never finished: IAM allows two keys per user), and returns once
// the new key works.
func (a *AWS) Rotate(ctx context.Context, clusterID string, current Credentials) (Credentials, error) {
	user := keyName(clusterID)
	keys, err := a.IAM.ListAccessKeys(ctx, &iam.ListAccessKeysInput{UserName: aws.String(user)})
	if apiCode(err) == "NoSuchEntity" {
		return Credentials{}, Permanent(fmt.Errorf("cluster %s has no IAM user to rotate a key for", clusterID))
	}
	if err != nil {
		return Credentials{}, fmt.Errorf("user %s keys: %w", user, err)
	}
	for _, k := range keys.AccessKeyMetadata {
		if aws.ToString(k.AccessKeyId) == current.AccessKey {
			continue
		}
		if _, err := a.IAM.DeleteAccessKey(ctx, &iam.DeleteAccessKeyInput{UserName: aws.String(user), AccessKeyId: k.AccessKeyId}); err != nil && apiCode(err) != "NoSuchEntity" {
			return Credentials{}, fmt.Errorf("user %s: delete key %s: %w", user, aws.ToString(k.AccessKeyId), err)
		}
	}
	k, err := a.IAM.CreateAccessKey(ctx, &iam.CreateAccessKeyInput{UserName: aws.String(user)})
	if err != nil {
		return Credentials{}, fmt.Errorf("user %s access key: %w", user, err)
	}
	cr := Credentials{AccessKey: aws.ToString(k.AccessKey.AccessKeyId), SecretKey: aws.ToString(k.AccessKey.SecretAccessKey)}
	if err := a.waitForKey(ctx, cr, BucketName(a.BucketPrefix, clusterID)); err != nil {
		return Credentials{}, err
	}
	return cr, nil
}

// Revoke deletes the old access key.
func (a *AWS) Revoke(ctx context.Context, clusterID string, old Credentials) error {
	if old.AccessKey == "" {
		return nil
	}
	_, err := a.IAM.DeleteAccessKey(ctx, &iam.DeleteAccessKeyInput{UserName: aws.String(keyName(clusterID)), AccessKeyId: aws.String(old.AccessKey)})
	if err != nil && apiCode(err) != "NoSuchEntity" {
		return fmt.Errorf("revoke key %s: %w", old.AccessKey, err)
	}
	return nil
}
