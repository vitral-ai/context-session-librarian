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
	for _, c := range []struct{ endpoint, sender, recipient string }{
		{"http://x.communication.azure.com", "a@b.test", "c@d.test"},
		{"https://evil.example", "a@b.test", "c@d.test"},
		{"https://x.communication.azure.com", "not mail", "c@d.test"},
		{"https://x.communication.azure.com", "a@b.test", ""},
	} {
		if _, err := NewACSMailer(c.endpoint, c.sender, c.recipient, fakeCredential{}); err == nil {
			t.Fatalf("accepted %+v", c)
		}
	}
	if _, err := NewACSMailer("https://x.unitedstates.communication.azure.com/", "DoNotReply@x.azurecomm.net", "luis.rueda@bizglo.com", fakeCredential{}); err != nil {
		t.Fatal(err)
	}
}
