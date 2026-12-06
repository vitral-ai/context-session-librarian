package control

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go/jetstream"
)

type machineProvisionIdentity struct {
	Machine   string `json:"machine"`
	PublicKey string `json:"public_key"`
	JWT       string `json:"machine_jwt"`
}

func (s *Service) signMachineProvisionIdentity(machine, publicKey string) (string, error) {
	claims := jwt.NewUserClaims(publicKey)
	claims.Name = "csl-adapter-" + machine + "-provision"
	claims.Sub.Allow = jwt.StringList{s.subject("adapter." + machine + ".provision")}
	claims.Resp = &jwt.ResponsePermission{MaxMsgs: 1, Expires: 15 * time.Second}
	issuer, err := s.config.Signer.PublicKey()
	if err != nil {
		return "", err
	}
	if issuer != s.config.Account {
		claims.IssuerAccount = s.config.Account
	}
	return claims.Encode(s.config.Signer)
}

// issueMachineProvisionIdentity is the owner-only migration path for existing
// hosts. The host generates and retains its seed; the owner submits its proof
// and returns the signed claim over the private installation path.
func (s *Service) issueMachineProvisionIdentity(ctx context.Context, body []byte) (machineProvisionIdentity, error) {
	var request struct {
		Action    string `json:"action"`
		Machine   string `json:"machine"`
		PublicKey string `json:"public_key"`
		Proof     string `json:"proof"`
	}
	if err := decode(body, &request); err != nil {
		return machineProvisionIdentity{}, err
	}
	if !provisionMachineName.MatchString(request.Machine) {
		return machineProvisionIdentity{}, invalid("invalid provision machine")
	}
	if !slices.Contains(s.config.ProvisionIdentityMachines, request.Machine) {
		return machineProvisionIdentity{}, forbidden("machine is outside the provisioning migration")
	}
	message := []byte("csl-machine-provision-v1\n" + s.config.Tenant + "\n" + request.Machine + "\n" + request.PublicKey)
	if !verifyUserKeyProof(request.PublicKey, request.Proof, message) {
		return machineProvisionIdentity{}, forbidden("invalid machine key proof")
	}
	// The joined-machine reservation uses the same machine label and is a
	// separate enrollment path. Migration must not issue a second listener.
	_, _, err := readState[commsMachineReservation](ctx, s.state, "comms-machine."+request.Machine)
	if err == nil {
		return machineProvisionIdentity{}, forbidden("machine has a join reservation")
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return machineProvisionIdentity{}, err
	}

	key := "machine-provision-identity." + request.Machine
	saved, _, err := readState[machineProvisionIdentity](ctx, s.state, key)
	if err == nil {
		if saved.PublicKey != request.PublicKey {
			return machineProvisionIdentity{}, forbidden("machine already has a provisioning identity")
		}
		return saved, nil
	}
	if !errors.Is(err, jetstream.ErrKeyNotFound) {
		return machineProvisionIdentity{}, err
	}
	token, err := s.signMachineProvisionIdentity(request.Machine, request.PublicKey)
	if err != nil {
		return machineProvisionIdentity{}, err
	}
	identity := machineProvisionIdentity{Machine: request.Machine, PublicKey: request.PublicKey, JWT: token}
	if err := writeState(ctx, s.state, key, identity, 0); err != nil {
		return machineProvisionIdentity{}, err
	}
	s.config.Logger.Info("control machine provision identity issued", "tenant", s.config.Tenant,
		"actor", "owner", "machine", request.Machine, "public_key", request.PublicKey)
	return identity, nil
}
