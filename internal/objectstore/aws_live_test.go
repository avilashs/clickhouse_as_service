package objectstore

// Live test of the AWS provisioner against an AWS-compatible endpoint (moto in development):
//
//	BASALT_TEST_AWS_ENDPOINT=http://127.0.0.1:5005 AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=… go test -run AWSLive ./internal/objectstore/
//
// It drives the real SDK through create, use, retry and delete, and reads every setting back. moto
// evaluates bucket policies without their conditions (moto/s3/models.py: "Conditions are not taken
// into account"), so the TLS-only Deny would refuse every request. The test therefore keeps that one
// call aside during Ensure, then applies the same document for real and reads it back. moto's IAM
// checks ignore Resource and Condition (moto/iam/access_control.py), so which bucket a key reaches is
// covered by the unit tests, not here.

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestAWSLive(t *testing.T) {
	endpoint := os.Getenv("BASALT_TEST_AWS_ENDPOINT")
	if endpoint == "" {
		t.Skip("BASALT_TEST_AWS_ENDPOINT not set")
	}
	ctx := context.Background()
	region := "ap-south-1"
	a, err := NewAWS(ctx, region, "live-basalt-", "/basalt/", os.Getenv("BASALT_TEST_AWS_BOUNDARY"), endpoint)
	if err != nil {
		t.Fatal(err)
	}
	a.KeyPoll = 200 * time.Millisecond
	s3c := a.S3.(*s3.Client)
	held := &heldPolicy{S3API: s3c}
	a.S3 = held
	iamc := a.IAM.(*iam.Client)
	id1 := fmt.Sprintf("l%011d", time.Now().UnixNano()%1e11)
	b1 := BucketName(a.BucketPrefix, id1)
	t.Cleanup(func() { _ = a.Delete(ctx, id1) })

	cr, err := a.Ensure(ctx, id1)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	t.Logf("bucket %s, user basalt-%s, key %s…", b1, id1, cr.AccessKey[:8])

	// --- the bucket, read back
	loc, err := s3c.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: aws.String(b1)})
	if err != nil || string(loc.LocationConstraint) != region {
		t.Errorf("location %v %v", loc, err)
	}
	pab, err := s3c.GetPublicAccessBlock(ctx, &s3.GetPublicAccessBlockInput{Bucket: aws.String(b1)})
	if err != nil || !aws.ToBool(pab.PublicAccessBlockConfiguration.BlockPublicAcls) || !aws.ToBool(pab.PublicAccessBlockConfiguration.RestrictPublicBuckets) {
		t.Errorf("public access block %+v %v", pab, err)
	}
	own, err := s3c.GetBucketOwnershipControls(ctx, &s3.GetBucketOwnershipControlsInput{Bucket: aws.String(b1)})
	if err != nil || own.OwnershipControls.Rules[0].ObjectOwnership != s3types.ObjectOwnershipBucketOwnerEnforced {
		t.Errorf("ownership %+v %v", own, err)
	}
	enc, err := s3c.GetBucketEncryption(ctx, &s3.GetBucketEncryptionInput{Bucket: aws.String(b1)})
	if err != nil || enc.ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm != s3types.ServerSideEncryptionAes256 {
		t.Errorf("encryption %+v %v", enc, err)
	}
	if held.policy == "" || held.owner != "123456789012" {
		t.Fatalf("Ensure did not set the bucket policy with the expected owner: %+v", held)
	}
	if _, err := s3c.PutBucketPolicy(ctx, &s3.PutBucketPolicyInput{Bucket: aws.String(b1), Policy: aws.String(held.policy)}); err != nil {
		t.Fatalf("the TLS-only policy was refused: %v", err)
	}
	pol, err := s3c.GetBucketPolicy(ctx, &s3.GetBucketPolicyInput{Bucket: aws.String(b1)})
	if err != nil || !strings.Contains(aws.ToString(pol.Policy), "aws:SecureTransport") {
		t.Errorf("policy %v %v", pol, err)
	}
	if _, err := s3c.DeleteBucketPolicy(ctx, &s3.DeleteBucketPolicyInput{Bucket: aws.String(b1)}); err != nil { // see above
		t.Fatal(err)
	}
	lc, err := s3c.GetBucketLifecycleConfiguration(ctx, &s3.GetBucketLifecycleConfigurationInput{Bucket: aws.String(b1)})
	if err != nil || aws.ToInt32(lc.Rules[0].AbortIncompleteMultipartUpload.DaysAfterInitiation) != 1 {
		t.Errorf("lifecycle %+v %v", lc, err)
	}
	tags, err := s3c.GetBucketTagging(ctx, &s3.GetBucketTaggingInput{Bucket: aws.String(b1)})
	if err != nil || !strings.Contains(fmt.Sprint(tagMap(tags.TagSet)), id1) {
		t.Errorf("tags %v %v", tags, err)
	}

	// --- the user, read back
	u, err := iamc.GetUser(ctx, &iam.GetUserInput{UserName: aws.String("basalt-" + id1)})
	if err != nil || aws.ToString(u.User.Path) != "/basalt/" {
		t.Fatalf("user %+v %v", u, err)
	}
	if b := os.Getenv("BASALT_TEST_AWS_BOUNDARY"); b != "" && (u.User.PermissionsBoundary == nil || aws.ToString(u.User.PermissionsBoundary.PermissionsBoundaryArn) != b) {
		t.Errorf("boundary %+v", u.User.PermissionsBoundary)
	}
	up, err := iamc.GetUserPolicy(ctx, &iam.GetUserPolicyInput{UserName: aws.String("basalt-" + id1), PolicyName: aws.String(userPolicyName)})
	if err != nil {
		t.Fatal(err)
	}
	doc, _ := url.QueryUnescape(aws.ToString(up.PolicyDocument)) // IAM returns policy documents URL-encoded
	if !strings.Contains(doc, `"arn:aws:s3:::`+b1+`/*"`) || !strings.Contains(doc, `"s3:ResourceAccount":"123456789012"`) {
		t.Errorf("user policy %s", doc)
	}

	// --- the cluster key writes like a server: many objects under per-replica prefixes, and an
	// upload it never finishes
	kc := a.NewS3(cr).(*s3.Client)
	for i := 0; i < 1100; i++ {
		if _, err := kc.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(b1), Key: aws.String(fmt.Sprintf("chi-x-default-0-%d-0/%05d", i%2, i)), Body: strings.NewReader("x")}); err != nil {
			t.Fatalf("put %d with the cluster key: %v", i, err)
		}
	}
	if _, err := kc.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: aws.String(b1), Key: aws.String("chi-x-default-0-0-0/big")}); err != nil {
		t.Fatalf("multipart with the cluster key: %v", err)
	}

	// --- a retry replaces the key
	cr2, err := a.Ensure(ctx, id1)
	if err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	keys, _ := iamc.ListAccessKeys(ctx, &iam.ListAccessKeysInput{UserName: aws.String("basalt-" + id1)})
	if len(keys.AccessKeyMetadata) != 1 || aws.ToString(keys.AccessKeyMetadata[0].AccessKeyId) != cr2.AccessKey {
		t.Errorf("keys after retry: %+v", keys.AccessKeyMetadata)
	}

	// --- delete removes everything; deleting again is a no-op
	if err := a.Delete(ctx, id1); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := s3c.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(b1)}); apiCode(err) != "NotFound" {
		t.Errorf("bucket after delete: %v", err)
	}
	if _, err := iamc.GetUser(ctx, &iam.GetUserInput{UserName: aws.String("basalt-" + id1)}); apiCode(err) != "NoSuchEntity" {
		t.Errorf("user after delete: %v", err)
	}
	if err := a.Delete(ctx, id1); err != nil {
		t.Errorf("second delete: %v", err)
	}
}

func tagMap(ts []s3types.Tag) map[string]string {
	m := map[string]string{}
	for _, t := range ts {
		m[aws.ToString(t.Key)] = aws.ToString(t.Value)
	}
	return m
}

// heldPolicy passes every call to the real client except PutBucketPolicy, which it records.
type heldPolicy struct {
	S3API
	policy, owner string
}

func (h *heldPolicy) PutBucketPolicy(_ context.Context, in *s3.PutBucketPolicyInput, _ ...func(*s3.Options)) (*s3.PutBucketPolicyOutput, error) {
	h.policy, h.owner = aws.ToString(in.Policy), aws.ToString(in.ExpectedBucketOwner)
	return &s3.PutBucketPolicyOutput{}, nil
}
