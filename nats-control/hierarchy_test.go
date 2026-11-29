package control

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestHierarchyPagesRespectEncodedLimitAndUTF8(t *testing.T) {
	document := strings.Repeat("é<—😀\n", 19000)
	var joined strings.Builder
	for offset := 0; ; {
		page, err := hierarchyPage(document, 123, offset, maxHierarchy)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(page)
		if err != nil || len(raw) > maxHierarchy || !utf8.ValidString(page.Markdown) || page.Revision != 123 {
			t.Fatalf("invalid page of %d encoded bytes: %v", len(raw), err)
		}
		joined.WriteString(page.Markdown)
		if page.NextOffset == 0 {
			break
		}
		if page.NextOffset != offset+len(page.Markdown) || !utf8.RuneStart(document[page.NextOffset]) {
			t.Fatal("next offset is not an exact UTF-8 byte boundary")
		}
		offset = page.NextOffset
	}
	if joined.String() != document {
		t.Fatal("paged hierarchy is not the original document")
	}
	for _, offset := range []int{-1, 1, len(document)} {
		if _, err := hierarchyPage(document, 123, offset, maxHierarchy); err == nil {
			t.Fatalf("accepted invalid offset %d", offset)
		}
	}
}
