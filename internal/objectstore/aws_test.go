package objectstore

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/iam"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
)

const testAccount = "111122223333"

func apiErr(code string) error { return &smithy.GenericAPIError{Code: code, Message: code} }

// ---------------------------------------------------------------- fake S3

type fakeBucket struct {
	owner, region string
	objects       map[string]bool // key -> present
	markers       []string        // delete markers (versioned bucket)
	uploads       []string
	config        map[string]any // what was put: "pab", "ownership", "encryption", "policy", "lifecycle", "tags"
}

type fakeS3 struct {
	mu      sync.Mutex
	buckets map[string]*fakeBucket
	// owners: names that exist in other accounts
	foreign map[string]bool
	// every bucket-level call and the owner it expected ("" = none)
	owners []string
	// key-check client: who is calling (empty for the control plane)
	asKey   string
	keyFail int // the key client fails this many times before working
	page    int // ListObjectVersions page size
}

func newFakeS3() *fakeS3 {
	return &fakeS3{buckets: map[string]*fakeBucket{}, foreign: map[string]bool{}, page: 1000}
}

func (f *fakeS3) bucket(name string, owner *string) (*fakeBucket, error) {
	f.owners = append(f.owners, aws.ToString(owner))
	if f.foreign[name] {
		return nil, apiErr("AccessDenied")
	}
	b, ok := f.buckets[name]
	if !ok {
		return nil, apiErr("NoSuchBucket")
	}
	if owner != nil && aws.ToString(owner) != b.owner {
		return nil, apiErr("AccessDenied")
	}
	return b, nil
}

func (f *fakeS3) CreateBucket(_ context.Context, in *s3.CreateBucketInput, _ ...func(*s3.Options)) (*s3.CreateBucketOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := aws.ToString(in.Bucket)
	if f.foreign[n] {
		return nil, apiErr("BucketAlreadyExists")
	}
	if _, ok := f.buckets[n]; ok {
		return nil, apiErr("BucketAlreadyOwnedByYou")
	}
	if in.ObjectOwnership != s3types.ObjectOwnershipBucketOwnerEnforced {
		return nil, fmt.Errorf("bucket created with object ownership %q", in.ObjectOwnership)
	}
	region := "us-east-1"
	if in.CreateBucketConfiguration != nil {
		region = string(in.CreateBucketConfiguration.LocationConstraint)
	}
	f.buckets[n] = &fakeBucket{owner: testAccount, region: region, objects: map[string]bool{}, config: map[string]any{}}
	return &s3.CreateBucketOutput{}, nil
}

func (f *fakeS3) HeadBucket(_ context.Context, in *s3.HeadBucketInput, _ ...func(*s3.Options)) (*s3.HeadBucketOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.bucket(aws.ToString(in.Bucket), in.ExpectedBucketOwner); err != nil {
		if apiCode(err) == "NoSuchBucket" {
			return nil, apiErr("NotFound") // HeadBucket has no body: the SDK reports NotFound
		}
		return nil, err
	}
	return &s3.HeadBucketOutput{}, nil
}

func (f *fakeS3) put(name string, owner *string, what string, v any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.bucket(name, owner)
	if err != nil {
		return err
	}
	b.config[what] = v
	return nil
}

func (f *fakeS3) PutPublicAccessBlock(_ context.Context, in *s3.PutPublicAccessBlockInput, _ ...func(*s3.Options)) (*s3.PutPublicAccessBlockOutput, error) {
	return &s3.PutPublicAccessBlockOutput{}, f.put(aws.ToString(in.Bucket), in.ExpectedBucketOwner, "pab", in.PublicAccessBlockConfiguration)
}
func (f *fakeS3) PutBucketOwnershipControls(_ context.Context, in *s3.PutBucketOwnershipControlsInput, _ ...func(*s3.Options)) (*s3.PutBucketOwnershipControlsOutput, error) {
	return &s3.PutBucketOwnershipControlsOutput{}, f.put(aws.ToString(in.Bucket), in.ExpectedBucketOwner, "ownership", in.OwnershipControls)
}
func (f *fakeS3) PutBucketEncryption(_ context.Context, in *s3.PutBucketEncryptionInput, _ ...func(*s3.Options)) (*s3.PutBucketEncryptionOutput, error) {
	return &s3.PutBucketEncryptionOutput{}, f.put(aws.ToString(in.Bucket), in.ExpectedBucketOwner, "encryption", in.ServerSideEncryptionConfiguration)
}
func (f *fakeS3) PutBucketPolicy(_ context.Context, in *s3.PutBucketPolicyInput, _ ...func(*s3.Options)) (*s3.PutBucketPolicyOutput, error) {
	return &s3.PutBucketPolicyOutput{}, f.put(aws.ToString(in.Bucket), in.ExpectedBucketOwner, "policy", aws.ToString(in.Policy))
}
func (f *fakeS3) PutBucketLifecycleConfiguration(_ context.Context, in *s3.PutBucketLifecycleConfigurationInput, _ ...func(*s3.Options)) (*s3.PutBucketLifecycleConfigurationOutput, error) {
	return &s3.PutBucketLifecycleConfigurationOutput{}, f.put(aws.ToString(in.Bucket), in.ExpectedBucketOwner, "lifecycle", in.LifecycleConfiguration)
}
func (f *fakeS3) PutBucketTagging(_ context.Context, in *s3.PutBucketTaggingInput, _ ...func(*s3.Options)) (*s3.PutBucketTaggingOutput, error) {
	return &s3.PutBucketTaggingOutput{}, f.put(aws.ToString(in.Bucket), in.ExpectedBucketOwner, "tags", in.Tagging)
}

func (f *fakeS3) ListObjectVersions(_ context.Context, in *s3.ListObjectVersionsInput, _ ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.bucket(aws.ToString(in.Bucket), in.ExpectedBucketOwner)
	if err != nil {
		return nil, err
	}
	var keys []string
	for k, ok := range b.objects {
		if ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	start := 0
	if in.KeyMarker != nil {
		m := aws.ToString(in.KeyMarker) // S3 lists the keys after the marker
		start = sort.Search(len(keys), func(i int) bool { return keys[i] > m })
	}
	end := min(start+f.page, len(keys))
	out := &s3.ListObjectVersionsOutput{IsTruncated: aws.Bool(end < len(keys))}
	for _, k := range keys[start:end] {
		out.Versions = append(out.Versions, s3types.ObjectVersion{Key: aws.String(k), VersionId: aws.String("null")})
	}
	if end < len(keys) {
		out.NextKeyMarker, out.NextVersionIdMarker = aws.String(keys[end-1]), aws.String("null")
	} else {
		for _, m := range b.markers {
			out.DeleteMarkers = append(out.DeleteMarkers, s3types.DeleteMarkerEntry{Key: aws.String(m), VersionId: aws.String("v1")})
		}
	}
	return out, nil
}

func (f *fakeS3) DeleteObjects(_ context.Context, in *s3.DeleteObjectsInput, _ ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.bucket(aws.ToString(in.Bucket), in.ExpectedBucketOwner)
	if err != nil {
		return nil, err
	}
	if len(in.Delete.Objects) > 1000 {
		return nil, apiErr("MalformedXML") // S3's limit per request
	}
	for _, o := range in.Delete.Objects {
		delete(b.objects, aws.ToString(o.Key))
		for i, m := range b.markers {
			if m == aws.ToString(o.Key) {
				b.markers = append(b.markers[:i], b.markers[i+1:]...)
				break
			}
		}
	}
	return &s3.DeleteObjectsOutput{}, nil
}

func (f *fakeS3) ListMultipartUploads(_ context.Context, in *s3.ListMultipartUploadsInput, _ ...func(*s3.Options)) (*s3.ListMultipartUploadsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.bucket(aws.ToString(in.Bucket), in.ExpectedBucketOwner)
	if err != nil {
		return nil, err
	}
	out := &s3.ListMultipartUploadsOutput{IsTruncated: aws.Bool(false)}
	for _, u := range b.uploads {
		out.Uploads = append(out.Uploads, s3types.MultipartUpload{Key: aws.String(u), UploadId: aws.String("id-" + u)})
	}
	return out, nil
}

func (f *fakeS3) AbortMultipartUpload(_ context.Context, in *s3.AbortMultipartUploadInput, _ ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.bucket(aws.ToString(in.Bucket), in.ExpectedBucketOwner)
	if err != nil {
		return nil, err
	}
	for i, u := range b.uploads {
		if u == aws.ToString(in.Key) {
			b.uploads = append(b.uploads[:i], b.uploads[i+1:]...)
			break
		}
	}
	return &s3.AbortMultipartUploadOutput{}, nil
}

func (f *fakeS3) DeleteBucket(_ context.Context, in *s3.DeleteBucketInput, _ ...func(*s3.Options)) (*s3.DeleteBucketOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, err := f.bucket(aws.ToString(in.Bucket), in.ExpectedBucketOwner)
	if err != nil {
		return nil, err
	}
	if len(b.objects) > 0 || len(b.markers) > 0 {
		return nil, apiErr("BucketNotEmpty")
	}
	delete(f.buckets, aws.ToString(in.Bucket))
	return &s3.DeleteBucketOutput{}, nil
}

// PutObject and DeleteObject are only used by the key check, through keyClient.
func (f *fakeS3) PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	return nil, fmt.Errorf("the control plane's own client must not write objects")
}
func (f *fakeS3) DeleteObject(context.Context, *s3.DeleteObjectInput, ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	return nil, fmt.Errorf("the control plane's own client must not delete objects")
}

// keyClient is the S3 client of one access key: it checks the key against the fake IAM.
type keyClient struct {
	*fakeS3
	iam *fakeIAM
	cr  Credentials
}

func (k keyClient) allowed(bucket string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.keyFail > 0 {
		k.keyFail--
		return apiErr("InvalidAccessKeyId") // IAM has not propagated the key yet
	}
	user, ok := k.iam.keyOwner(k.cr)
	if !ok {
		return apiErr("InvalidAccessKeyId")
	}
	var doc struct {
		Statement []struct {
			Resource any
		}
	}
	_ = json.Unmarshal([]byte(k.iam.policy(user)), &doc)
	for _, st := range doc.Statement {
		if fmt.Sprint(st.Resource) == "arn:aws:s3:::"+bucket+"/*" {
			return nil
		}
	}
	return apiErr("AccessDenied")
}

func (k keyClient) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if err := k.allowed(aws.ToString(in.Bucket)); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.buckets[aws.ToString(in.Bucket)].objects[aws.ToString(in.Key)] = true
	return &s3.PutObjectOutput{}, nil
}

func (k keyClient) DeleteObject(_ context.Context, in *s3.DeleteObjectInput, _ ...func(*s3.Options)) (*s3.DeleteObjectOutput, error) {
	if err := k.allowed(aws.ToString(in.Bucket)); err != nil {
		return nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.buckets[aws.ToString(in.Bucket)].objects, aws.ToString(in.Key))
	return &s3.DeleteObjectOutput{}, nil
}

// ---------------------------------------------------------------- fake IAM and STS

type fakeUser struct {
	path, boundary string
	tags           []iamtypes.Tag
	policies       map[string]string
	keys           map[string]string // id -> secret
}

type fakeIAM struct {
	mu    sync.Mutex
	users map[string]*fakeUser
	n     int
}

func newFakeIAM() *fakeIAM { return &fakeIAM{users: map[string]*fakeUser{}} }

func (f *fakeIAM) keyOwner(cr Credentials) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for name, u := range f.users {
		if s, ok := u.keys[cr.AccessKey]; ok && s == cr.SecretKey {
			return name, true
		}
	}
	return "", false
}

func (f *fakeIAM) policy(user string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.users[user].policies[userPolicyName]
}

func (f *fakeIAM) user(name *string) (*fakeUser, error) {
	u, ok := f.users[aws.ToString(name)]
	if !ok {
		return nil, apiErr("NoSuchEntity")
	}
	return u, nil
}

func (f *fakeIAM) GetUser(_ context.Context, in *iam.GetUserInput, _ ...func(*iam.Options)) (*iam.GetUserOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, err := f.user(in.UserName)
	if err != nil {
		return nil, err
	}
	return &iam.GetUserOutput{User: &iamtypes.User{UserName: in.UserName, Path: aws.String(u.path)}}, nil
}

func (f *fakeIAM) CreateUser(_ context.Context, in *iam.CreateUserInput, _ ...func(*iam.Options)) (*iam.CreateUserOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.users[aws.ToString(in.UserName)]; ok {
		return nil, apiErr("EntityAlreadyExists")
	}
	f.users[aws.ToString(in.UserName)] = &fakeUser{path: aws.ToString(in.Path), boundary: aws.ToString(in.PermissionsBoundary), tags: in.Tags,
		policies: map[string]string{}, keys: map[string]string{}}
	return &iam.CreateUserOutput{}, nil
}

func (f *fakeIAM) PutUserPolicy(_ context.Context, in *iam.PutUserPolicyInput, _ ...func(*iam.Options)) (*iam.PutUserPolicyOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, err := f.user(in.UserName)
	if err != nil {
		return nil, err
	}
	u.policies[aws.ToString(in.PolicyName)] = aws.ToString(in.PolicyDocument)
	return &iam.PutUserPolicyOutput{}, nil
}

func (f *fakeIAM) DeleteUserPolicy(_ context.Context, in *iam.DeleteUserPolicyInput, _ ...func(*iam.Options)) (*iam.DeleteUserPolicyOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, err := f.user(in.UserName)
	if err != nil {
		return nil, err
	}
	if _, ok := u.policies[aws.ToString(in.PolicyName)]; !ok {
		return nil, apiErr("NoSuchEntity")
	}
	delete(u.policies, aws.ToString(in.PolicyName))
	return &iam.DeleteUserPolicyOutput{}, nil
}

func (f *fakeIAM) ListAccessKeys(_ context.Context, in *iam.ListAccessKeysInput, _ ...func(*iam.Options)) (*iam.ListAccessKeysOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, err := f.user(in.UserName)
	if err != nil {
		return nil, err
	}
	out := &iam.ListAccessKeysOutput{}
	for id := range u.keys {
		out.AccessKeyMetadata = append(out.AccessKeyMetadata, iamtypes.AccessKeyMetadata{AccessKeyId: aws.String(id)})
	}
	return out, nil
}

func (f *fakeIAM) CreateAccessKey(_ context.Context, in *iam.CreateAccessKeyInput, _ ...func(*iam.Options)) (*iam.CreateAccessKeyOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, err := f.user(in.UserName)
	if err != nil {
		return nil, err
	}
	if len(u.keys) >= 2 {
		return nil, apiErr("LimitExceeded") // IAM allows two keys per user
	}
	f.n++
	id, secret := fmt.Sprintf("AKIA%012d", f.n), fmt.Sprintf("secret-%d", f.n)
	u.keys[id] = secret
	return &iam.CreateAccessKeyOutput{AccessKey: &iamtypes.AccessKey{AccessKeyId: aws.String(id), SecretAccessKey: aws.String(secret)}}, nil
}

func (f *fakeIAM) DeleteAccessKey(_ context.Context, in *iam.DeleteAccessKeyInput, _ ...func(*iam.Options)) (*iam.DeleteAccessKeyOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, err := f.user(in.UserName)
	if err != nil {
		return nil, err
	}
	delete(u.keys, aws.ToString(in.AccessKeyId))
	return &iam.DeleteAccessKeyOutput{}, nil
}

func (f *fakeIAM) DeleteUser(_ context.Context, in *iam.DeleteUserInput, _ ...func(*iam.Options)) (*iam.DeleteUserOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	u, err := f.user(in.UserName)
	if err != nil {
		return nil, err
	}
	if len(u.keys) > 0 || len(u.policies) > 0 {
		return nil, apiErr("DeleteConflict")
	}
	delete(f.users, aws.ToString(in.UserName))
	return &iam.DeleteUserOutput{}, nil
}

type fakeSTS struct{}

func (fakeSTS) GetCallerIdentity(context.Context, *sts.GetCallerIdentityInput, ...func(*sts.Options)) (*sts.GetCallerIdentityOutput, error) {
	return &sts.GetCallerIdentityOutput{Account: aws.String(testAccount), Arn: aws.String("arn:aws:sts::" + testAccount + ":assumed-role/basalt-control-plane/x")}, nil
}

func newTestAWS(region string) (*AWS, *fakeS3, *fakeIAM) {
	fs, fi := newFakeS3(), newFakeIAM()
	a := &AWS{Region: region, BucketPrefix: "acme-basalt-", PermissionsBoundary: "arn:aws:iam::" + testAccount + ":policy/basalt-cluster-boundary",
		S3: fs, IAM: fi, STS: fakeSTS{}, KeyPoll: time.Millisecond, KeyWait: time.Second}
	a.NewS3 = func(cr Credentials) S3API { return keyClient{fakeS3: fs, iam: fi, cr: cr} }
	return a, fs, fi
}

// ---------------------------------------------------------------- tests

func TestAWSEnsureSetsUpBucketAndScopedUser(t *testing.T) {
	ctx := context.Background()
	a, fs, fi := newTestAWS("ap-south-1")
	cr, err := a.Ensure(ctx, "c1")
	if err != nil {
		t.Fatal(err)
	}
	b := fs.buckets["acme-basalt-c1"]
	if b == nil || b.region != "ap-south-1" {
		t.Fatalf("bucket not created in the region: %+v", b)
	}
	pab := b.config["pab"].(*s3types.PublicAccessBlockConfiguration)
	if !aws.ToBool(pab.BlockPublicAcls) || !aws.ToBool(pab.IgnorePublicAcls) || !aws.ToBool(pab.BlockPublicPolicy) || !aws.ToBool(pab.RestrictPublicBuckets) {
		t.Errorf("public access not fully blocked: %+v", pab)
	}
	if r := b.config["ownership"].(*s3types.OwnershipControls).Rules[0].ObjectOwnership; r != s3types.ObjectOwnershipBucketOwnerEnforced {
		t.Errorf("ACLs not disabled: %s", r)
	}
	if alg := b.config["encryption"].(*s3types.ServerSideEncryptionConfiguration).Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm; alg != s3types.ServerSideEncryptionAes256 {
		t.Errorf("encryption %s", alg)
	}
	if p := b.config["policy"].(string); !strings.Contains(p, `"aws:SecureTransport":"false"`) || !strings.Contains(p, `"Effect":"Deny"`) {
		t.Errorf("bucket policy does not refuse plain HTTP: %s", p)
	}
	lc := b.config["lifecycle"].(*s3types.BucketLifecycleConfiguration).Rules[0]
	if aws.ToInt32(lc.AbortIncompleteMultipartUpload.DaysAfterInitiation) != 1 || lc.Status != s3types.ExpirationStatusEnabled {
		t.Errorf("lifecycle %+v", lc)
	}
	tags := map[string]string{}
	for _, tg := range b.config["tags"].(*s3types.Tagging).TagSet {
		tags[aws.ToString(tg.Key)] = aws.ToString(tg.Value)
	}
	if tags["basalt:cluster"] != "c1" {
		t.Errorf("bucket tags %v", tags)
	}
	for i, o := range fs.owners {
		if o != testAccount {
			t.Errorf("bucket call %d without the expected owner", i)
		}
	}
	u := fi.users["basalt-c1"]
	if u == nil || u.path != "/basalt/" || u.boundary != a.PermissionsBoundary {
		t.Fatalf("user %+v", u)
	}
	if len(u.keys) != 1 || u.keys[cr.AccessKey] != cr.SecretKey {
		t.Errorf("returned key is not the user's only key: %v", u.keys)
	}
	// the policy: this bucket, this account, object and listing rights only
	var doc struct {
		Statement []struct {
			Effect    string
			Action    []string
			Resource  string
			Condition map[string]map[string]string
		}
	}
	if err := json.Unmarshal([]byte(u.policies[userPolicyName]), &doc); err != nil {
		t.Fatal(err)
	}
	resources := map[string]bool{}
	for _, st := range doc.Statement {
		resources[st.Resource] = true
		if st.Effect != "Allow" || st.Condition["StringEquals"]["s3:ResourceAccount"] != testAccount {
			t.Errorf("statement not limited to this account: %+v", st)
		}
		for _, act := range st.Action {
			if strings.Contains(act, "*") || strings.HasPrefix(act, "s3:PutBucket") || strings.HasPrefix(act, "s3:DeleteBucket") {
				t.Errorf("key may %s", act)
			}
		}
	}
	if len(resources) != 2 || !resources["arn:aws:s3:::acme-basalt-c1"] || !resources["arn:aws:s3:::acme-basalt-c1/*"] {
		t.Errorf("policy resources %v", resources)
	}
	if len(b.objects) != 0 {
		t.Errorf("the key check left objects: %v", b.objects)
	}
}

func TestAWSEnsureAgainReplacesTheKey(t *testing.T) {
	ctx := context.Background()
	a, _, fi := newTestAWS("us-east-1")
	first, err := a.Ensure(ctx, "c1")
	if err != nil {
		t.Fatal(err)
	}
	// a retry whose first result was never stored: the old key goes, one key remains
	for i := 0; i < 3; i++ {
		cr, err := a.Ensure(ctx, "c1")
		if err != nil {
			t.Fatalf("retry %d: %v", i, err)
		}
		if keys := fi.users["basalt-c1"].keys; len(keys) != 1 || keys[cr.AccessKey] != cr.SecretKey {
			t.Fatalf("retry %d: keys %v", i, keys)
		}
	}
	if _, ok := fi.users["basalt-c1"].keys[first.AccessKey]; ok {
		t.Error("the unstored first key is still active")
	}
}

func TestAWSUSEast1HasNoLocationConstraint(t *testing.T) {
	a, fs, _ := newTestAWS("us-east-1")
	if _, err := a.Ensure(context.Background(), "c1"); err != nil {
		t.Fatal(err)
	}
	if r := fs.buckets["acme-basalt-c1"].region; r != "us-east-1" {
		t.Errorf("region %s", r)
	}
}

func TestAWSRefusesForeignBucketAndUser(t *testing.T) {
	ctx := context.Background()
	a, fs, fi := newTestAWS("eu-west-1")
	fs.foreign["acme-basalt-c1"] = true
	_, err := a.Ensure(ctx, "c1")
	if !IsPermanent(err) || !strings.Contains(err.Error(), "another AWS account") {
		t.Fatalf("a name taken by another account must fail for good: %v", err)
	}
	if len(fi.users) != 0 {
		t.Error("a user was created for a bucket we do not own")
	}

	fi.users["basalt-c2"] = &fakeUser{path: "/", policies: map[string]string{}, keys: map[string]string{"AKIAOTHER": "s"}}
	_, err = a.Ensure(ctx, "c2")
	if !IsPermanent(err) {
		t.Fatalf("a user outside the platform's path must not be adopted: %v", err)
	}
	if u := fi.users["basalt-c2"]; len(u.policies) != 0 || len(u.keys) != 1 {
		t.Errorf("foreign user changed: %+v", u)
	}
	if err := a.Delete(ctx, "c2"); !IsPermanent(err) {
		t.Errorf("a user outside the platform's path must not be deleted: %v", err)
	}
	if fi.users["basalt-c2"] == nil {
		t.Error("foreign user deleted")
	}
}

func TestAWSWaitsForTheKey(t *testing.T) {
	a, fs, _ := newTestAWS("eu-west-1")
	fs.keyFail = 3
	if _, err := a.Ensure(context.Background(), "c1"); err != nil {
		t.Fatalf("should wait out IAM propagation: %v", err)
	}
	a2, fs2, _ := newTestAWS("eu-west-1")
	fs2.keyFail = 1 << 30
	a2.KeyWait = 20 * time.Millisecond
	if _, err := a2.Ensure(context.Background(), "c1"); err == nil || !strings.Contains(err.Error(), "did not work") {
		t.Fatalf("a key that never works must fail Ensure: %v", err)
	}
}

func TestAWSDeleteRemovesEverything(t *testing.T) {
	ctx := context.Background()
	a, fs, fi := newTestAWS("eu-west-1")
	if _, err := a.Ensure(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Ensure(ctx, "c2"); err != nil {
		t.Fatal(err)
	}
	b := fs.buckets["acme-basalt-c1"]
	for i := 0; i < 2500; i++ { // more than one page and more than one DeleteObjects batch
		b.objects[fmt.Sprintf("chi-c1-default-0-%d-0/%05d", i%2, i)] = true
	}
	b.markers = []string{"old/marker"}
	b.uploads = []string{"chi-c1-default-0-0-0/big"}
	fs.page = 1000
	if err := a.Delete(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := fs.buckets["acme-basalt-c1"]; ok {
		t.Error("bucket still there")
	}
	if _, ok := fi.users["basalt-c1"]; ok {
		t.Error("user still there")
	}
	if fs.buckets["acme-basalt-c2"] == nil || fi.users["basalt-c2"] == nil {
		t.Error("another cluster's bucket or user was touched")
	}
	if err := a.Delete(ctx, "c1"); err != nil {
		t.Errorf("deleting again must be a no-op: %v", err)
	}
	if err := a.Delete(ctx, "never-existed"); err != nil {
		t.Errorf("a cluster without a bucket: %v", err)
	}
}

func TestAWSDeleteLeavesAForeignBucketAlone(t *testing.T) {
	a, fs, _ := newTestAWS("eu-west-1")
	fs.foreign["acme-basalt-c1"] = true
	if err := a.Delete(context.Background(), "c1"); err == nil {
		t.Fatal("a bucket of another account must not be treated as gone or emptied")
	}
}

func TestAWSRotateAndRevoke(t *testing.T) {
	ctx := context.Background()
	a, _, fi := newTestAWS("eu-west-1")
	old, err := a.Ensure(ctx, "c1")
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.Rotate(ctx, "c1", old)
	if err != nil {
		t.Fatal(err)
	}
	// a retry: IAM allows two keys per user, so the unused one must go before another is made
	next, err := a.Rotate(ctx, "c1", old)
	if err != nil {
		t.Fatalf("retried rotation: %v", err)
	}
	keys := fi.users["basalt-c1"].keys
	if len(keys) != 2 || keys[old.AccessKey] == "" || keys[next.AccessKey] != next.SecretKey {
		t.Fatalf("keys after rotation: %v", keys)
	}
	if _, ok := keys[first.AccessKey]; ok {
		t.Error("the unused key of the first attempt is still active")
	}
	if err := a.Revoke(ctx, "c1", old); err != nil {
		t.Fatal(err)
	}
	if err := a.Revoke(ctx, "c1", old); err != nil {
		t.Fatalf("revoking twice: %v", err)
	}
	if len(keys) != 1 || keys[next.AccessKey] == "" {
		t.Fatalf("after revoke: %v", keys)
	}
	if _, err := a.Rotate(ctx, "cnone", Credentials{}); !IsPermanent(err) {
		t.Errorf("rotating a cluster without a user must fail for good: %v", err)
	}
}
