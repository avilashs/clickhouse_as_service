package engine

import "testing"

func TestResolveSecretsXML(t *testing.T) {
	cs := "BlobEndpoint=https://a.blob.core.windows.net/;SharedAccessSignature=sv=2023&sr=c&sig=a<b>"
	got, err := ResolveSecrets("v: "+SecretXMLRef("c/1")+" raw: "+SecretRef("c/1"), func(string) (string, error) { return cs, nil })
	if err != nil {
		t.Fatal(err)
	}
	want := "v: BlobEndpoint=https://a.blob.core.windows.net/;SharedAccessSignature=sv=2023&amp;sr=c&amp;sig=a&lt;b&gt; raw: " + cs
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if n := SecretNames(SecretXMLRef("c/1")); len(n) != 1 || n[0] != "c/1" {
		t.Errorf("names %v", n)
	}
}
