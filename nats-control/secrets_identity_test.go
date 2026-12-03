package control

import "testing"

func TestCSLSecretsIsReservedName(t *testing.T) {
	if isRegisteredName("csl-secrets") {
		t.Fatal("an agent could enroll as csl-secrets and share the service's inbox prefix")
	}
	if !AgentNameValid("csl-secrets") || !isRegisteredName("sec-service") {
		t.Fatal("name rules changed unexpectedly")
	}
}
