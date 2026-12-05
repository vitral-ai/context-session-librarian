package secrets

import (
	"context"
	"errors"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/security/keyvault/azsecrets"
)

// ServiceCredential is the service's user-assigned managed identity with
// clientID; with devFallback and no clientID, DefaultAzureCredential (DEV only).
func ServiceCredential(clientID string, devFallback bool) (azcore.TokenCredential, error) {
	switch {
	case clientID != "":
		return azidentity.NewManagedIdentityCredential(&azidentity.ManagedIdentityCredentialOptions{
			ID: azidentity.ClientID(clientID),
		})
	case devFallback:
		return azidentity.NewDefaultAzureCredential(nil)
	default:
		return nil, errors.New("managed identity client ID is required (dev fallback is off)")
	}
}

// AzureVault reads and writes Key Vault secrets with the service's identity.
type AzureVault struct {
	client *azsecrets.Client
}

// NewAzureVault uses the user-assigned managed identity with clientID. With
// devFallback set and no clientID it uses DefaultAzureCredential (DEV only).
func NewAzureVault(vaultURL, clientID string, devFallback bool) (*AzureVault, error) {
	credential, err := ServiceCredential(clientID, devFallback)
	if err != nil {
		return nil, err
	}
	client, err := azsecrets.NewClient(vaultURL, credential, nil)
	if err != nil {
		return nil, err
	}
	return &AzureVault{client: client}, nil
}

func (v *AzureVault) List(ctx context.Context) ([]VaultEntry, error) {
	var entries []VaultEntry
	pager := v.client.NewListSecretPropertiesPager(nil)
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, sanitize(err)
		}
		for _, item := range page.Value {
			if item == nil || item.ID == nil || (item.Managed != nil && *item.Managed) {
				continue
			}
			if item.Attributes != nil && item.Attributes.Enabled != nil && !*item.Attributes.Enabled {
				continue
			}
			tags := make(map[string]string, len(item.Tags))
			for key, value := range item.Tags {
				if value != nil {
					tags[key] = *value
				}
			}
			entries = append(entries, VaultEntry{Name: item.ID.Name(), Tags: tags})
		}
	}
	return entries, nil
}

func (v *AzureVault) Get(ctx context.Context, name string) (string, error) {
	response, err := v.client.GetSecret(ctx, name, "", nil)
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.StatusCode == http.StatusNotFound {
		return "", ErrVaultNotFound
	}
	if err != nil {
		return "", sanitize(err)
	}
	if response.Value == nil {
		return "", ErrVaultNotFound
	}
	return *response.Value, nil
}

func (v *AzureVault) Set(ctx context.Context, name, value string, tags map[string]string) error {
	_, err := v.client.SetSecret(ctx, name, azsecrets.SetSecretParameters{Value: &value, Tags: azureTags(tags)}, nil)
	return sanitize(err)
}

func (v *AzureVault) SetTags(ctx context.Context, name string, tags map[string]string) error {
	_, err := v.client.UpdateSecretProperties(ctx, name, "", azsecrets.UpdateSecretPropertiesParameters{Tags: azureTags(tags)}, nil)
	return sanitize(err)
}

func azureTags(tags map[string]string) map[string]*string {
	out := make(map[string]*string, len(tags))
	for key, value := range tags {
		out[key] = &value
	}
	return out
}

// sanitize keeps only the status of an Azure error. Responses to writes echo
// request bodies in some error paths; never let a value reach a log.
func sanitize(err error) error {
	if err == nil {
		return nil
	}
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) {
		return errors.New("key vault request failed: " + http.StatusText(responseErr.StatusCode) + " (" + responseErr.ErrorCode + ")")
	}
	return errors.New("key vault request failed")
}
