package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
	control "github.com/vitral-ai/context-session-librarian/nats-control"
)

func main() {
	tenant, err := run()
	if err != nil {
		slog.Error("control stopped", "tenant", tenant, "error", err)
		os.Exit(1)
	}
}

func run() (string, error) {
	tenant := flag.String("tenant", "vi", "tenant ID")
	account := flag.String("account", "", "public NATS account key")
	broker := flag.String("nats", "", "active primary NATS URL")
	creds := flag.String("credentials", "", "path to csl-control credentials")
	ca := flag.String("ca", "", "trusted DEV CA file")
	signerFile := flag.String("signer-file", "", "path to the tenant user-signing seed")
	domains := flag.String("domains", "", "comma-separated authorized JetStream domains")
	upgrade := flag.String("upgrade-command", "", "command operators provide to upgrade CSL")
	revoke := flag.String("revoke-helper", "", "tenant-scoped account JWT updater")
	create := flag.String("create-tenant-helper", "", "delegated operator tenant provisioner")
	erase := flag.String("allow-erase-tenant", "", "exact disposable tenant ID authorized for erasure")
	mirrorBroker := flag.String("mirror-nats", "", "private standby NATS URL")
	mirrorCreds := flag.String("mirror-credentials", "", "read-only standby SYS credentials file")
	mirrorInbox := flag.String("mirror-inbox-prefix", "", "scoped standby SYS reply prefix")
	mirrorServer := flag.String("mirror-server", "", "expected standby server name")
	pairPeerBroker := flag.String("pair-peer-nats", "", "private TLS endpoint of the opposite pair-state mirror")
	pairPeerDomain := flag.String("pair-peer-domain", "", "JetStream domain of the opposite broker")
	pairPeerCreds := flag.String("pair-peer-credentials", "", "read-only pair-state peer credential")
	pairPeerInbox := flag.String("pair-peer-inbox-prefix", "", "scoped peer reply prefix")
	unprovisioned := flag.String("unprovisioned-machines", "", "comma-separated machines without provisioning, where the owner delegate may issue credentials")
	rebindMachines := flag.String("rebind-machines", "", "comma-separated destination machine handlers verified for rebind")
	provisionIdentityMachines := flag.String("provision-identity-machines", "", "comma-separated existing machines eligible for owner-issued provision listener credentials")
	provisionCreds := flag.String("provision-credentials", "", "scoped machine provisioning RPC credential")
	commsJoinCreds := flag.String("comms-join-credentials", "", "scoped control responder credential for the private comms join relay")
	ownerDelegate := flag.String("owner-delegate", "", "registered orchestrator on the scoped delegated admin subject")
	disableDeliveryExpiry := flag.Bool("disable-delivery-expiry", false, "keep handoff RPCs active while deferring published-message expiry")
	telemetryHelper := flag.String("machine-telemetry-helper", "", "absolute path to the node-local machine metrics publisher")
	telemetryPlacement := flag.String("machine-telemetry-placement", "", "comma-separated verified agent=machine overrides")
	outageLatch := flag.Bool("machine-outage-latch", false, "publish persisted outage state and transitions with the matched telemetry helper")
	serviceProfile := flag.String("issue-service-user", "", "issue one fixed service user profile (csl-secrets, owner-delegate, auth-callout or codex-approver) locally and exit; for codex-approver, -owner-delegate is the approver's registered name")
	serviceOut := flag.String("out", "", "with -issue-service-user and no -public-key: credentials file to create (0600); with -gen-auth-signing-key: seed file (0640); never overwritten")
	genAuthKey := flag.Bool("gen-auth-signing-key", false, "with -out: create a new AUTH account signing seed file (0640, never overwritten) and print only its public key")
	calloutCreds := flag.String("auth-callout-credentials", "", "callout service user credentials in the AUTH account; enables the runtime OIDC exchange")
	calloutIssuerFile := flag.String("auth-callout-issuer-file", "", "AUTH account (signing) seed that signs authorization responses")
	calloutIssuerAccount := flag.String("auth-callout-issuer-account", "", "AUTH account public key, when the issuer seed is a signing key")
	servicePublic := flag.String("public-key", "", "with -issue-service-user: user public key; prints only the signed JWT")
	flag.Parse()
	if *genAuthKey {
		return *tenant, generateAuthSigningKey(*serviceOut)
	}
	if *serviceProfile != "" {
		return *tenant, issueServiceUser(*serviceProfile, *tenant, *account, *signerFile, *ownerDelegate, *servicePublic, *serviceOut, *domains)
	}
	placement, err := parseTelemetryPlacement(*telemetryPlacement)
	if err != nil {
		return *tenant, err
	}
	if *telemetryHelper != "" && !filepath.IsAbs(*telemetryHelper) {
		return *tenant, errors.New("machine telemetry helper must be an absolute path")
	}
	if len(placement) > 0 && *telemetryHelper == "" {
		return *tenant, errors.New("machine telemetry placement requires its publisher")
	}
	if *outageLatch && *telemetryHelper == "" {
		return *tenant, errors.New("machine outage latch requires its publisher")
	}
	if *broker == "" || *creds == "" || *signerFile == "" {
		return *tenant, errors.New("nats, credentials and signer-file are required")
	}
	if err := validateBrokerURL(*broker); err != nil {
		return *tenant, err
	}
	if err := verifyCredentialAccount(*creds, *account); err != nil {
		return *tenant, err
	}
	seed, err := os.ReadFile(*signerFile)
	if err != nil {
		return *tenant, errors.New("unable to read the account signing seed")
	}
	defer clear(seed)
	signer, err := nkeys.FromSeed(trim(seed))
	if err != nil {
		return *tenant, errors.New("invalid account signing seed")
	}
	defer signer.Wipe()
	options := []nats.Option{nats.Name("csl-control"), nats.UserCredentials(*creds), nats.Timeout(5 * time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			slog.Error("broker connection error", "tenant", *tenant, "error", err)
		}),
	}
	if *ca != "" {
		options = append(options, nats.RootCAs(*ca))
	}
	conn, err := nats.Connect(*broker, options...)
	if err != nil {
		return *tenant, err
	}
	defer conn.Close()
	config := control.Config{Tenant: *tenant, Account: *account, Signer: signer, Upgrade: *upgrade, EraseTenant: *erase, OwnerDelegate: *ownerDelegate}
	if *unprovisioned != "" {
		config.UnprovisionedMachines = strings.Split(*unprovisioned, ",")
	}
	config.DisableDeliveryExpiry = *disableDeliveryExpiry
	config.TelemetryPlacement = placement
	config.EnableOutageLatch = *outageLatch
	if *provisionIdentityMachines != "" {
		config.ProvisionIdentityMachines = strings.Split(*provisionIdentityMachines, ",")
	}
	if *provisionCreds != "" {
		if err := verifyCredentialAccount(*provisionCreds, *account); err != nil {
			return *tenant, err
		}
		provisionOpts := []nats.Option{nats.Name("csl-control-provision"), nats.UserCredentials(*provisionCreds),
			nats.CustomInboxPrefix("_INBOX.csl." + *tenant + ".csl-control.provision"), nats.Timeout(5 * time.Second),
			nats.IgnoreDiscoveredServers()}
		if *ca != "" {
			provisionOpts = append(provisionOpts, nats.RootCAs(*ca))
		}
		provision, err := nats.Connect(*broker, provisionOpts...)
		if err != nil {
			return *tenant, errors.New("unable to configure the machine provisioning connection")
		}
		defer provision.Close()
		config.ProvisionConn = provision
		config.RebindMachines = strings.Split(*rebindMachines, ",")
	}
	if *pairPeerBroker != "" || *pairPeerDomain != "" || *pairPeerCreds != "" || *pairPeerInbox != "" {
		config.Domains = strings.Split(*domains, ",")
		if *pairPeerBroker == "" || *pairPeerDomain == "" || *pairPeerCreds == "" ||
			*pairPeerInbox != "_INBOX.csl."+*tenant+".pair-peer" ||
			len(config.Domains) != 2 || config.Domains[0] == config.Domains[1] ||
			!slices.Contains(config.Domains, *pairPeerDomain) {
			return *tenant, errors.New("pair peer requires all flags and two distinct JetStream domains")
		}
		if err := validateBrokerURL(*pairPeerBroker); err != nil {
			return *tenant, err
		}
		if err := verifyCredentialAccount(*pairPeerCreds, *account); err != nil {
			return *tenant, err
		}
		peerOpts := []nats.Option{nats.Name("csl-control-pair-peer"), nats.UserCredentials(*pairPeerCreds),
			nats.CustomInboxPrefix(*pairPeerInbox), nats.Timeout(3 * time.Second), nats.RetryOnFailedConnect(true),
			nats.IgnoreDiscoveredServers()}
		if *ca != "" {
			peerOpts = append(peerOpts, nats.RootCAs(*ca))
		}
		peer, err := nats.Connect(*pairPeerBroker, peerOpts...)
		if err != nil {
			return *tenant, err
		}
		defer peer.Close()
		writerDomain := config.Domains[0]
		if writerDomain == *pairPeerDomain {
			writerDomain = config.Domains[1]
		}
		config.VerifyPairs = control.PairPeer(peer, *pairPeerDomain, writerDomain)
	}
	if *mirrorBroker != "" || *mirrorCreds != "" || *mirrorInbox != "" || *mirrorServer != "" {
		if *mirrorBroker == "" || *mirrorCreds == "" || *mirrorInbox == "" || *mirrorServer == "" {
			return *tenant, errors.New("all mirror monitoring flags are required")
		}
		if err := validateBrokerURL(*mirrorBroker); err != nil {
			return *tenant, err
		}
		mirrorOpts := []nats.Option{nats.Name("csl-control-mirror-monitor"), nats.UserCredentials(*mirrorCreds),
			nats.CustomInboxPrefix(*mirrorInbox), nats.Timeout(3 * time.Second), nats.RetryOnFailedConnect(true)}
		if *ca != "" {
			mirrorOpts = append(mirrorOpts, nats.RootCAs(*ca))
		}
		monitor, err := nats.Connect(*mirrorBroker, mirrorOpts...)
		if err != nil {
			return *tenant, errors.New("unable to configure the standby monitor")
		}
		defer monitor.Close()
		config.MirrorProbe = control.MirrorProbe(monitor, *mirrorServer, *account)
	}

	if *domains != "" {
		config.Domains = strings.Split(*domains, ",")
	}
	if *revoke != "" {
		config.RevokeUsers = func(ctx context.Context, keys []string, at time.Time) error {
			args := append([]string{*tenant, *account, at.Format(time.RFC3339)}, keys...)
			if err := exec.CommandContext(ctx, *revoke, args...).Run(); err != nil {
				return errors.New("tenant account JWT update failed")
			}
			return nil
		}
	}
	if *create != "" {
		config.CreateTenant = func(ctx context.Context, request control.TenantRequest) (control.TenantInfo, error) {
			out, err := exec.CommandContext(ctx, *create, request.Tenant,
				strconv.FormatInt(request.StorageBytes, 10), strconv.FormatInt(request.FileBytes, 10),
				strconv.Itoa(request.RatePerMinute)).Output()
			if err != nil {
				return control.TenantInfo{}, errors.New("tenant provisioning failed")
			}
			var info control.TenantInfo
			if json.Unmarshal(out, &info) != nil || info.Tenant != request.Tenant ||
				!nkeys.IsValidPublicAccountKey(info.Account) {
				return control.TenantInfo{}, errors.New("tenant provisioner returned an invalid public identity")
			}
			return info, nil
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *commsJoinCreds != "" {
		if config.VerifyPairs == nil || config.EraseTenant != "" || *commsJoinCreds == *creds || *commsJoinCreds == *provisionCreds {
			return *tenant, errors.New("comms join requires its own credential and pair verification")
		}
		if err := verifyCredentialAccount(*commsJoinCreds, *account); err != nil {
			return *tenant, err
		}
		joinOpts := []nats.Option{nats.Name("csl-control-comms-join"), nats.UserCredentials(*commsJoinCreds),
			nats.Timeout(5 * time.Second), nats.IgnoreDiscoveredServers()}
		if *ca != "" {
			joinOpts = append(joinOpts, nats.RootCAs(*ca))
		}
		join, err := nats.Connect(*broker, joinOpts...)
		if err != nil {
			return *tenant, errors.New("unable to configure the private comms join responder")
		}
		defer join.Close()
		config.CommsJoinConn = join
		config.EnableCommsEnrollment = true
	}
	service, err := control.Open(ctx, conn, config)
	if err != nil {
		return *tenant, err
	}
	subscriptions, err := service.Subscribe()
	if err != nil {
		return *tenant, err
	}
	if *calloutCreds != "" {
		callout, closeCallout, err := openCallout(*broker, *ca, *calloutCreds, *calloutIssuerFile, *calloutIssuerAccount)
		if err != nil {
			return *tenant, err
		}
		defer closeCallout()
		sub, err := service.SubscribeCallout(callout)
		if err != nil {
			return *tenant, err
		}
		subscriptions = append(subscriptions, sub)
		slog.Info("runtime OIDC exchange ready", "tenant", *tenant)
	}
	defer func() {
		for _, sub := range subscriptions {
			_ = sub.Unsubscribe()
		}
	}()
	slog.Info("control ready", "tenant", *tenant)
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	// Keep revision catch-up well ahead of the one-minute delete-marker TTL
	// without increasing the cadence of delivery, notices, or telemetry.
	const indexInterval = 10 * time.Second
	indexTicker := time.NewTicker(indexInterval)
	defer indexTicker.Stop()
	runWork := func(work func(context.Context) error) {
		tick, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		if err := work(tick); err != nil && ctx.Err() == nil {
			slog.Error("control scheduling pass failed", "tenant", *tenant, "error", err)
		}
	}
	runMinute := func() {
		if *telemetryHelper != "" {
			if err := publishMachineTelemetry(ctx, *telemetryHelper, service.SampleMachineTelemetry,
				service.AcknowledgeOutageEvents); err != nil && ctx.Err() == nil {
				slog.Error("control machine telemetry failed", "tenant", *tenant, "error", err)
			}
		}
		runWork(service.Tick)
	}
	runMinute()
	for {
		select {
		case <-ctx.Done():
			return *tenant, nil
		case <-ticker.C:
			runMinute()
		case <-indexTicker.C:
			refresh, cancel := context.WithTimeout(ctx, indexInterval)
			err := service.ReconcileMessageIndexes(refresh)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Error("control index reconciliation failed", "tenant", *tenant, "error", err)
			}
		case <-service.RevocationsReady():
			runWork(service.ApplyRevocations)
		}
	}
}

func verifyCredentialAccount(path, account string) error {
	material, err := os.ReadFile(path)
	if err != nil {
		return errors.New("unable to read the control credentials")
	}
	defer clear(material)
	token, err := jwt.ParseDecoratedJWT(material)
	if err != nil {
		return errors.New("invalid control credentials")
	}
	claims, err := jwt.DecodeUserClaims(token)
	if err != nil {
		return errors.New("invalid control user claims")
	}
	boundAccount := claims.IssuerAccount
	if boundAccount == "" {
		boundAccount = claims.Issuer
	}
	if boundAccount != account {
		return errors.New("control credentials belong to a different tenant account")
	}
	return nil
}

func validateBrokerURL(raw string) error {
	broker, err := url.Parse(raw)
	if err != nil || broker.Hostname() == "" || broker.User != nil || broker.RawQuery != "" {
		return errors.New("invalid broker URL")
	}
	switch broker.Scheme {
	case "tls", "wss":
		return nil
	case "nats":
		ip := net.ParseIP(broker.Hostname())
		if broker.Hostname() == "localhost" || (ip != nil && ip.IsLoopback()) {
			return nil
		}
	}
	return errors.New("broker TLS is required outside localhost")
}

func trim(seed []byte) []byte {
	// nkeys expects the encoded seed with no trailing newline.
	for len(seed) > 0 && (seed[len(seed)-1] == '\n' || seed[len(seed)-1] == '\r') {
		seed = seed[:len(seed)-1]
	}
	return seed
}

// issueServiceUser runs on the host that will use the credential. The seed is
// generated here and written only to a new 0600 file; stdout carries the
// public key and permissions, or the JWT when the caller kept its own seed.
func issueServiceUser(profile, tenant, account, signerFile, delegate, publicKey, out, domains string) error {
	if signerFile == "" || !nkeys.IsValidPublicAccountKey(account) {
		return errors.New("-issue-service-user requires -signer-file and -account")
	}
	if (publicKey == "") == (out == "") {
		return errors.New("give exactly one of -out (generate here) or -public-key (sign only)")
	}
	seed, err := os.ReadFile(signerFile)
	if err != nil {
		return errors.New("unable to read the account signing seed")
	}
	defer clear(seed)
	signer, err := nkeys.FromSeed(trim(seed))
	if err != nil {
		return errors.New("invalid account signing seed")
	}
	defer signer.Wipe()
	var domainList []string
	if domains != "" {
		domainList = strings.Split(domains, ",")
	}
	token, userSeed, err := control.IssueServiceUser(signer, account, profile, tenant, delegate, publicKey, domainList)
	if err != nil {
		return err
	}
	defer clear(userSeed)
	claims, err := jwt.DecodeUserClaims(token)
	if err != nil {
		return err
	}
	if publicKey != "" {
		fmt.Println(token)
		return nil
	}
	config, err := jwt.FormatUserConfig(token, userSeed)
	if err != nil {
		return err
	}
	defer clear(config)
	file, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("unable to create %s (it must not exist): %w", out, err)
	}
	if _, err := file.Write(config); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	fmt.Printf("issued %s user %s\npub: %s\nsub: %s\n", profile, claims.Subject,
		strings.Join(claims.Pub.Allow, " "), strings.Join(claims.Sub.Allow, " "))
	return nil
}

// openCallout connects the callout service user and loads the response issuer.
func openCallout(broker, ca, creds, issuerFile, issuerAccount string) (control.CalloutConfig, func(), error) {
	if issuerFile == "" || (issuerAccount != "" && !nkeys.IsValidPublicAccountKey(issuerAccount)) {
		return control.CalloutConfig{}, nil, errors.New("auth callout needs -auth-callout-issuer-file and a valid issuer account")
	}
	seed, err := os.ReadFile(issuerFile)
	if err != nil {
		return control.CalloutConfig{}, nil, errors.New("unable to read the auth callout issuer seed")
	}
	defer clear(seed)
	issuer, err := nkeys.FromSeed(trim(seed))
	if err != nil {
		return control.CalloutConfig{}, nil, errors.New("invalid auth callout issuer seed")
	}
	if public, err := issuer.PublicKey(); err != nil || !nkeys.IsValidPublicAccountKey(public) {
		issuer.Wipe()
		return control.CalloutConfig{}, nil, errors.New("auth callout issuer must be an account key")
	}
	options := []nats.Option{nats.Name("csl-control-callout"), nats.UserCredentials(creds), nats.Timeout(5 * time.Second)}
	if ca != "" {
		options = append(options, nats.RootCAs(ca))
	}
	conn, err := nats.Connect(broker, options...)
	if err != nil {
		issuer.Wipe()
		return control.CalloutConfig{}, nil, errors.New("unable to connect the auth callout user")
	}
	config := control.CalloutConfig{Conn: conn, Issuer: issuer, IssuerAccount: issuerAccount,
		Verifier: control.NewGitHubOIDCVerifier()}
	return config, func() { conn.Close(); issuer.Wipe() }, nil
}

// generateAuthSigningKey creates an AUTH account signing key on this host.
// The seed goes only to a new file (0640, so the service group can read it);
// stdout carries the public key for the operator to add to the AUTH account.
func generateAuthSigningKey(out string) error {
	if out == "" {
		return errors.New("-gen-auth-signing-key requires -out")
	}
	key, err := nkeys.CreateAccount()
	if err != nil {
		return err
	}
	defer key.Wipe()
	seed, err := key.Seed()
	if err != nil {
		return err
	}
	defer clear(seed)
	public, err := key.PublicKey()
	if err != nil {
		return err
	}
	file, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return fmt.Errorf("unable to create %s (it must not exist): %w", out, err)
	}
	if _, err := file.Write(append(seed, '\n')); err != nil {
		file.Close()
		_ = os.Remove(out)
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	fmt.Println(public)
	return nil
}
