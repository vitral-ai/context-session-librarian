package secrets

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
)

type fakeCredential struct{}

func (fakeCredential) GetToken(_ context.Context, options policy.TokenRequestOptions) (azcore.AccessToken, error) {
	if len(options.Scopes) != 1 || options.Scopes[0] != "https://communication.azure.com/.default" {
		return azcore.AccessToken{}, context.Canceled
	}
	return azcore.AccessToken{Token: "canary-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestACSMailerSends(t *testing.T) {
	var got acsMessage
	status := http.StatusAccepted
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/emails:send" || r.URL.Query().Get("api-version") != "2023-03-31" ||
			r.Header.Get("Authorization") != "Bearer canary-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(status)
	}))
	defer server.Close()
	mailer := &ACSMailer{endpoint: server.URL, sender: "DoNotReply@example.test", recipient: "person@example.test",
		credential: fakeCredential{}, client: server.Client()}
	if err := mailer.Alert(context.Background(), "subject", "body\n"); err != nil {
		t.Fatal(err)
	}
	if got.SenderAddress != "DoNotReply@example.test" || len(got.Recipients.To) != 1 || got.Recipients.To[0].Address != "person@example.test" ||
		got.Content.Subject != "subject" || got.Content.PlainText != "body\n" {
		t.Fatalf("message: %+v", got)
	}
	status = http.StatusBadRequest
	if err := mailer.Alert(context.Background(), "subject", "body"); err == nil || err.Error() != "alert mail: status 400" {
		t.Fatalf("error: %v", err)
	}
}

func TestNewACSMailerChecks(t *testing.T) {
	for _, endpoint := range []string{
		"http://x.communication.azure.com",
		"https://evil.example",
		"https://evil.example/x.communication.azure.com",
		"https://evil.example?.communication.azure.com",
		"https://evil.example#.communication.azure.com",
		"https://evil.example/?x=.communication.azure.com",
		"https://x.communication.azure.com@evil.example",
		"https://user@x.communication.azure.com",
		"https://user:pw@x.communication.azure.com",
		"https://x.communication.azure.com:8443",
		"https://x.communication.azure.com/path",
		"https://x.communication.azure.com/?q=1",
		"https://x.communication.azure.com/#f",
		"https://x.communication.azure.com?",
		"https://x.communication.azure.com.evil.example",
		"https://evilcommunication.azure.com",
		"https://.communication.azure.com",
		"https://a.b.c.communication.azure.com",
		"https://X.communication.azure.com",
		"https://x.communication.azure.com%2f",
		"https:x.communication.azure.com",
		"//x.communication.azure.com",
		"",
	} {
		if _, err := NewACSMailer(endpoint, "a@b.test", "c@d.test", fakeCredential{}); err == nil {
			t.Errorf("accepted endpoint %q", endpoint)
		}
	}
	for _, c := range []struct{ sender, recipient string }{{"not mail", "c@d.test"}, {"a@b.test", ""}} {
		if _, err := NewACSMailer("https://x.communication.azure.com", c.sender, c.recipient, fakeCredential{}); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
	for endpoint, origin := range map[string]string{
		"https://x.unitedstates.communication.azure.com/": "https://x.unitedstates.communication.azure.com",
		"https://csl-dev-acs.communication.azure.com":     "https://csl-dev-acs.communication.azure.com",
	} {
		mailer, err := NewACSMailer(endpoint, "DoNotReply@x.azurecomm.net", "luis.rueda@bizglo.com", fakeCredential{})
		if err != nil || mailer.endpoint != origin {
			t.Fatalf("%q: %v %v", endpoint, mailer, err)
		}
	}
}

// A redirect from the ACS origin is never followed, so the token stays there.
func TestACSMailerDoesNotFollowRedirects(t *testing.T) {
	leaked := make(chan string, 1)
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked <- r.Header.Get("Authorization")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer other.Close()
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+"/emails:send", http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	client := noRedirectClient()
	client.Transport = origin.Client().Transport
	mailer := &ACSMailer{endpoint: origin.URL, sender: "DoNotReply@example.test", recipient: "person@example.test",
		credential: fakeCredential{}, client: client}
	if err := mailer.Alert(context.Background(), "subject", "body"); err == nil || err.Error() != "alert mail: status 307" {
		t.Fatalf("error: %v", err)
	}
	select {
	case got := <-leaked:
		t.Fatalf("redirect followed; other host got authorization %t", got != "")
	case <-time.After(100 * time.Millisecond):
	}
}
