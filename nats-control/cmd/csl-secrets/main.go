// Command csl-secrets serves csl.<tenant>.ctl.secrets.* from Azure Key Vault.
// It runs as the systemd unit csl-secrets; stop it with `systemctl stop csl-secrets`.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/vitral-ai/context-session-librarian/nats-control/secrets"
)

// defaultPersonAlertEmail receives "agent is blocked" alerts unless
// person_alert_email says otherwise.
const defaultPersonAlertEmail = "luis.rueda@bizglo.com"

type config struct {
	Tenant                string `json:"tenant"`
	NATSURL               string `json:"nats_url"`
	Credentials           string `json:"credentials"`
	CA                    string `json:"ca"`
	JetStreamDomain       string `json:"jetstream_domain"`
	StateBucket           string `json:"state_bucket"`
	SecretsBucket         string `json:"secrets_bucket"`
	VaultURL              string `json:"vault_url"`
	ManagedIdentityClient string `json:"managed_identity_client_id"`
	DevCredentialFallback bool   `json:"dev_credential_fallback"`
	OwnerDelegate         string `json:"owner_delegate"` // ignored; kept so old configs still load
	PersonIdentity        string `json:"person_identity"`
	CodexLoginCollection  string `json:"codex_login_collection"`
	ApproverTimeout       string `json:"approver_timeout"`
	CodexPersonHint       string `json:"codex_person_hint"`
	CodexApprover         string `json:"codex_approver"`
	PersonAlertEmail      string `json:"person_alert_email"`
	AlertACSEndpoint      string `json:"alert_acs_endpoint"`
	AlertSender           string `json:"alert_sender"`
	ReindexInterval       string `json:"reindex_interval"`
	AuditTTL              string `json:"audit_ttl"`
	MaxInFlight           int    `json:"max_in_flight"`
}

func main() {
	path := flag.String("config", "/etc/csl-secrets/config.json", "service config file")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(*path, logger); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("csl-secrets stopped", "error", err)
		os.Exit(1)
	}
}

func loadConfig(path string) (config, error) {
	cfg := config{Tenant: "vi", StateBucket: "CSL_STATE", SecretsBucket: "CSL_SECRETS", PersonAlertEmail: defaultPersonAlertEmail}
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	decoder := json.NewDecoder(bytesReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, errors.New("config is not valid JSON for csl-secrets: " + err.Error())
	}
	if cfg.NATSURL == "" || cfg.Credentials == "" || cfg.VaultURL == "" {
		return cfg, errors.New("config needs nats_url, credentials and vault_url")
	}
	if cfg.ManagedIdentityClient == "" && !cfg.DevCredentialFallback {
		return cfg, errors.New("config needs managed_identity_client_id (dev_credential_fallback is off)")
	}
	return cfg, nil
}

func duration(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	return time.ParseDuration(raw)
}

func run(path string, logger *slog.Logger) error {
	cfg, err := loadConfig(path)
	if err != nil {
		return err
	}
	reindex, err := duration(cfg.ReindexInterval)
	if err != nil {
		return errors.New("reindex_interval: " + err.Error())
	}
	auditTTL, err := duration(cfg.AuditTTL)
	if err != nil {
		return errors.New("audit_ttl: " + err.Error())
	}
	approverTimeout, err := duration(cfg.ApproverTimeout)
	if err != nil {
		return errors.New("approver_timeout: " + err.Error())
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Scoped by the service's NATS user: _INBOX.csl.<tenant>.csl-secrets.>
	options := []nats.Option{
		nats.CustomInboxPrefix("_INBOX.csl." + cfg.Tenant + ".csl-secrets"),
		nats.Name("csl-secrets"), nats.UserCredentials(cfg.Credentials),
		nats.MaxReconnects(-1), nats.ReconnectWait(2 * time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { logger.Warn("nats disconnected", "error", err) }),
		nats.ReconnectHandler(func(conn *nats.Conn) { logger.Info("nats reconnected", "server", conn.ConnectedUrlRedacted()) }),
	}
	if cfg.CA != "" {
		options = append(options, nats.RootCAs(cfg.CA))
	}
	conn, err := nats.Connect(cfg.NATSURL, options...)
	if err != nil {
		return err
	}
	defer conn.Close()
	var js jetstream.JetStream
	if cfg.JetStreamDomain != "" {
		js, err = jetstream.NewWithDomain(conn, cfg.JetStreamDomain)
	} else {
		js, err = jetstream.New(conn)
	}
	if err != nil {
		return err
	}
	state, err := js.KeyValue(ctx, cfg.StateBucket)
	if err != nil {
		return errors.New("open state bucket: " + err.Error())
	}
	store, err := js.KeyValue(ctx, cfg.SecretsBucket)
	if err != nil {
		return errors.New("open secrets bucket: " + err.Error())
	}
	vault, err := secrets.NewAzureVault(cfg.VaultURL, cfg.ManagedIdentityClient, cfg.DevCredentialFallback)
	if err != nil {
		return err
	}
	var alerter secrets.Alerter
	if cfg.AlertACSEndpoint != "" {
		credential, err := secrets.ServiceCredential(cfg.ManagedIdentityClient, cfg.DevCredentialFallback)
		if err != nil {
			return err
		}
		mailer, err := secrets.NewACSMailer(cfg.AlertACSEndpoint, cfg.AlertSender, cfg.PersonAlertEmail, credential)
		if err != nil {
			return err
		}
		alerter = mailer
	} else {
		logger.Warn("person alert email is off: alert_acs_endpoint is not set")
	}
	service, err := secrets.New(state, store, vault, secrets.Options{
		Tenant: cfg.Tenant, PersonIdentity: cfg.PersonIdentity, Logger: logger, Alerter: alerter,
		CodexLoginCollection: cfg.CodexLoginCollection, ApproverTimeout: approverTimeout, CodexPersonHint: cfg.CodexPersonHint, CodexApprover: cfg.CodexApprover,
		ReindexInterval: reindex, AuditTTL: auditTTL, MaxInFlight: cfg.MaxInFlight,
	})
	if err != nil {
		return err
	}
	subscriptions, err := service.Subscribe(conn)
	if err != nil {
		return err
	}
	if err := conn.FlushTimeout(5 * time.Second); err != nil {
		return err
	}
	if cfg.OwnerDelegate != "" {
		logger.Warn("owner_delegate is no longer used: assignment powers come from a role with assigns_roles")
	}
	logger.Info("csl-secrets serving", "tenant", cfg.Tenant, "subject", service.Subject())
	err = service.Run(ctx)
	for _, subscription := range subscriptions {
		_ = subscription.Drain()
	}
	_ = conn.Drain()
	return err
}

func bytesReader(raw []byte) *bytes.Reader { return bytes.NewReader(raw) }
