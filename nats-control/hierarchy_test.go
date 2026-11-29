package control

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestHierarchyResponseFitsEncodedLimit(t *testing.T) {
	prefix, err := json.Marshal(hierarchyDocument{^uint64(0), "a"})
	if err != nil {
		t.Fatal(err)
	}
	boundary := strings.Repeat("a", maxHierarchy-len(prefix)+1)
	if err := validateHierarchySize(boundary, 1024*1024); err != nil {
		t.Fatal(err)
	}
	if err := validateHierarchySize(boundary+"a", 1024*1024); err == nil {
		t.Fatal("accepted an encoded payload above the shared limit")
	}
	if err := validateHierarchySize(strings.Repeat("<", maxHierarchy/3), 1024*1024); err == nil {
		t.Fatal("ignored JSON escaping when checking the payload")
	}
	if err := validateHierarchySize(boundary, maxHierarchy-1); err == nil {
		t.Fatal("ignored the broker payload ceiling")
	}
}
