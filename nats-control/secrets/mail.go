package secrets

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
)

var mailAddress = regexp.MustCompile(`^[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,190}\.[A-Za-z]{2,24}$`)

// ACSMailer sends person alerts through Azure Communication Services Email
// with the service's own Entra identity: no stored sender credential.
type ACSMailer struct {
	endpoint   string // https://<resource>.<region>.communication.azure.com
	sender     string // DoNotReply@<managed domain>
	recipient  string
	credential azcore.TokenCredential
	client     *http.Client
}

// NewACSMailer checks the endpoint and addresses. The identity needs an ACS
// role that may send email (e.g. Communication and Email Service Owner).
func NewACSMailer(endpoint, sender, recipient string, credential azcore.TokenCredential) (*ACSMailer, error) {
	endpoint = strings.TrimRight(endpoint, "/")
	if !strings.HasPrefix(endpoint, "https://") || !strings.HasSuffix(endpoint, ".communication.azure.com") {
		return nil, errors.New("alert endpoint must be https://<resource>.communication.azure.com")
	}
	if !mailAddress.MatchString(sender) || !mailAddress.MatchString(recipient) {
		return nil, errors.New("alert sender and recipient must be email addresses")
	}
	return &ACSMailer{endpoint: endpoint, sender: sender, recipient: recipient, credential: credential,
		client: &http.Client{Timeout: 30 * time.Second}}, nil
}

type acsAddress struct {
	Address string `json:"address"`
}

type acsMessage struct {
	SenderAddress string `json:"senderAddress"`
	Recipients    struct {
		To []acsAddress `json:"to"`
	} `json:"recipients"`
	Content struct {
		Subject   string `json:"subject"`
		PlainText string `json:"plainText"`
	} `json:"content"`
}

func (m *ACSMailer) Alert(ctx context.Context, subject, body string) error {
	token, err := m.credential.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{"https://communication.azure.com/.default"}})
	if err != nil {
		return errors.New("alert mail: no token for the service identity")
	}
	var message acsMessage
	message.SenderAddress = m.sender
	message.Recipients.To = []acsAddress{{Address: m.recipient}}
	message.Content.Subject, message.Content.PlainText = subject, body
	payload, _ := json.Marshal(message)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, m.endpoint+"/emails:send?api-version=2023-03-31", bytes.NewReader(payload))
	if err != nil {
		return errors.New("alert mail: bad request")
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+token.Token)
	response, err := m.client.Do(request)
	if err != nil {
		return errors.New("alert mail: request failed")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		return errors.New("alert mail: status " + strconv.Itoa(response.StatusCode))
	}
	return nil
}
