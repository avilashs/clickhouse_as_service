package config

import (
	"strings"
	"testing"
)

func setenv(t *testing.T, kv map[string]string) {
	for k, v := range kv {
		t.Setenv(k, v)
	}
}

func TestAWSObjectStoreConfig(t *testing.T) {
	setenv(t, map[string]string{
		"BASALT_OBJECT_PROVISIONER":   "aws",
		"BASALT_OBJECT_REGION":        "ap-south-1",
		"BASALT_OBJECT_BUCKET_PREFIX": "acme-basalt-",
		"BASALT_OBJECT_EGRESS_CIDRS":  "52.219.0.0/16,3.5.208.0/22",
	})
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	o := c.Cell.Storage.Object
	if o == nil || o.Endpoint != "https://s3.ap-south-1.amazonaws.com" || o.Port != 443 || !o.VirtualHosted || o.Region != "ap-south-1" {
		t.Fatalf("target %+v", o)
	}
	if o.Bucket("cabc123def45") != "acme-basalt-cabc123def45" {
		t.Errorf("bucket %s", o.Bucket("cabc123def45"))
	}
	if c.ObjectStore.Provisioner != "aws" || c.ObjectStore.AWSIAMPath != "/basalt/" {
		t.Errorf("provisioner %+v", c.ObjectStore)
	}
}

func TestAWSObjectStoreConfigErrors(t *testing.T) {
	base := map[string]string{"BASALT_OBJECT_PROVISIONER": "aws", "BASALT_OBJECT_REGION": "eu-west-1", "BASALT_OBJECT_EGRESS_CIDRS": "52.218.0.0/17"}
	for name, tc := range map[string]struct {
		set  map[string]string
		want string
	}{
		"no egress":              {map[string]string{"BASALT_OBJECT_EGRESS_CIDRS": ""}, "BASALT_OBJECT_EGRESS_CIDRS is required"},
		"no region":              {map[string]string{"BASALT_OBJECT_REGION": "", "BASALT_OBJECT_ENDPOINT": "https://s3.eu-west-1.amazonaws.com"}, "BASALT_OBJECT_REGION is required"},
		"uppercase prefix":       {map[string]string{"BASALT_OBJECT_BUCKET_PREFIX": "Acme-"}, "lowercase"},
		"double hyphen":          {map[string]string{"BASALT_OBJECT_BUCKET_PREFIX": "acme--"}, "single hyphens"},
		"too long":               {map[string]string{"BASALT_OBJECT_BUCKET_PREFIX": strings.Repeat("a", 52)}, "51"},
		"reserved prefix":        {map[string]string{"BASALT_OBJECT_BUCKET_PREFIX": "sthree-a-"}, "reserved"},
		"bad addressing":         {map[string]string{"BASALT_OBJECT_ADDRESSING": "sideways"}, "virtual or path"},
		"IAM path without slash": {map[string]string{"BASALT_OBJECT_AWS_IAM_PATH": "basalt"}, "start and end with /"},
	} {
		t.Run(name, func(t *testing.T) {
			setenv(t, base)
			setenv(t, tc.set)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want an error with %q, got %v", tc.want, err)
			}
		})
	}
}

// The Garage fixture keeps path-style addressing and the default bucket names.
func TestGarageObjectStoreDefaults(t *testing.T) {
	setenv(t, map[string]string{"BASALT_OBJECT_ENDPOINT": "http://backup-store.basalt-system.svc:3900"})
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	o := c.Cell.Storage.Object
	if o.VirtualHosted || o.Bucket("c1") != "basalt-c1" || c.ObjectStore.Provisioner != "garage" || o.Port != 3900 {
		t.Errorf("target %+v provisioner %s", o, c.ObjectStore.Provisioner)
	}
}
