package control

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

func TestServiceUserProfilesAreFixed(t *testing.T) {
	account, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	public, _ := account.PublicKey()
	if _, _, err := IssueServiceUser(account, public, "anything", "vi", "", "", nil); err == nil ||
		!strings.Contains(err.Error(), "csl-secrets") {
		t.Fatalf("unknown profile not refused with the allowed list: %v", err)
	}
	if _, _, err := IssueServiceUser(account, public, ProfileSecrets, "vi", "", "", nil); err == nil {
		t.Fatal("csl-secrets without the delegate route was issued")
	}
	if _, _, err := IssueServiceUser(account, public, ProfileOwnerDelegate, "vi", "", "", nil); err == nil {
		t.Fatal("owner-delegate without a delegate name was issued")
	}
	token, seed, err := IssueServiceUser(account, public, ProfileSecrets, "vi", "comms-orchestrator", "", nil)
	if err != nil || len(seed) == 0 {
		t.Fatalf("csl-secrets not issued: %v", err)
	}
	claims, err := jwt.DecodeUserClaims(token)
	if err != nil {
		t.Fatal(err)
	}
	wantPub := []string{"_INBOX.csl.vi.*.secrets.>", "csl.vi.approve.codex", "$JS.API.STREAM.INFO.KV_CSL_STATE",
		"$JS.API.DIRECT.GET.KV_CSL_STATE.$KV.CSL_STATE.agent.>", "$JS.API.DIRECT.GET.KV_CSL_STATE.$KV.CSL_STATE.revoked.>",
		"$JS.API.STREAM.INFO.KV_CSL_SECRETS", "$JS.API.DIRECT.GET.KV_CSL_SECRETS.>", "$JS.API.CONSUMER.CREATE.KV_CSL_SECRETS.>",
		"$JS.API.CONSUMER.DELETE.KV_CSL_SECRETS.>", "$KV.CSL_SECRETS.>"}
	wantSub := []string{"csl.vi.ctl.secrets.*", "_INBOX.csl.vi.csl-secrets.>", "csl.vi.ctl.secrets.delegated.comms-orchestrator"}
	if !slices.Equal(claims.Pub.Allow, wantPub) || !slices.Equal(claims.Sub.Allow, wantSub) ||
		claims.Resp == nil || claims.Resp.MaxMsgs != 1 || claims.Expires != 0 || claims.Name != "csl-secrets" {
		t.Fatalf("csl-secrets permissions differ from runbook 05: pub=%v sub=%v", claims.Pub.Allow, claims.Sub.Allow)
	}
	user, _ := nkeys.CreateUser()
	userPublic, _ := user.PublicKey()
	token, seed, err = IssueServiceUser(account, public, ProfileOwnerDelegate, "vi", "comms-orchestrator", userPublic, nil)
	if err != nil || seed != nil {
		t.Fatalf("sign-only issuance returned a seed or failed: %v", err)
	}
	claims, _ = jwt.DecodeUserClaims(token)
	if claims.Subject != userPublic ||
		!slices.Equal(claims.Pub.Allow, []string{"csl.vi.delegated.comms-orchestrator", "csl.vi.ctl.secrets.delegated.comms-orchestrator"}) ||
		!slices.Equal(claims.Sub.Allow, []string{"_INBOX.csl.vi.delegated.comms-orchestrator.>"}) {
		t.Fatalf("owner-delegate permissions wrong: %v %v", claims.Pub.Allow, claims.Sub.Allow)
	}
	authAccount, _ := nkeys.CreateAccount()
	authPublic, _ := authAccount.PublicKey()
	token, _, err = IssueServiceUser(authAccount, authPublic, ProfileAuthCallout, "vi", "", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	claims, _ = jwt.DecodeUserClaims(token)
	if claims.Name != "csl-control-callout" || claims.Issuer != authPublic || len(claims.Pub.Allow) != 0 ||
		!slices.Equal(claims.Sub.Allow, []string{"$SYS.REQ.USER.AUTH"}) || claims.Resp == nil || claims.Resp.MaxMsgs != 1 ||
		len(claims.Pub.Deny)+len(claims.Sub.Deny) != 0 {
		t.Fatalf("auth-callout user is not limited to answering authorization requests: %+v", claims.Permissions)
	}
	if _, _, err := IssueServiceUser(account, public, ProfileCodexApprover, "vi", "", "", nil); err == nil {
		t.Fatal("codex-approver without its identity name was issued")
	}
	token, _, err = IssueServiceUser(account, public, ProfileCodexApprover, "vi", "codex-approver", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	claims, _ = jwt.DecodeUserClaims(token)
	if claims.Name != "codex-approver" || !slices.Equal(claims.Pub.Allow, []string{"csl.vi.ctl.secrets.codex-approver"}) ||
		!slices.Equal(claims.Sub.Allow, []string{"csl.vi.approve.codex", "_INBOX.csl.vi.codex-approver.>"}) ||
		claims.Resp == nil || claims.Resp.MaxMsgs != 1 || claims.Resp.Expires != 20*time.Minute || claims.Expires != 0 {
		t.Fatalf("codex-approver permissions wrong: pub=%v sub=%v", claims.Pub.Allow, claims.Sub.Allow)
	}
}

func TestServiceUserBrokerBoundary(t *testing.T) {
	broker := localBroker(t)
	public, _ := broker.account.PublicKey()
	token, seed, err := IssueServiceUser(broker.account, public, ProfileSecrets, "vi", "comms-orchestrator", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	denied := make(chan error, 8)
	conn := fixtureConnect(t, broker.url, "csl-secrets", credentials{JWT: token, Seed: string(seed)},
		nats.CustomInboxPrefix("_INBOX.csl.vi.csl-secrets"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { denied <- err }))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := conn.SubscribeSync("csl.vi.ctl.secrets.some-agent"); err != nil {
		t.Fatal(err)
	}
	if err := conn.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-denied:
		t.Fatalf("allowed subscription was denied: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	for _, subject := range []string{"csl.vi.ctl.status.x", "$KV.CSL_STATE.agent.x", "_INBOX.foo",
		"$JS.API.CONSUMER.CREATE.KV_CSL_STATE.x"} {
		if err := conn.Publish(subject, []byte("{}")); err != nil {
			t.Fatal(err)
		}
		if err := conn.FlushWithContext(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-denied:
			if !strings.Contains(strings.ToLower(err.Error()), "permissions violation") {
				t.Fatalf("%s: %v", subject, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("broker allowed %s for csl-secrets", subject)
		}
	}
}
