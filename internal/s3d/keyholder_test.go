package s3d

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lightwebinc/bstore/internal/publish"
)

// s3d signs with an embedded key: an identity directory a wallet holds the
// key for (bstore init -wallet) is refused, not opened keyless.
func TestEmbeddedOnly(t *testing.T) {
	dir := t.TempDir()
	if err := embeddedOnly(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, publish.KeyholderFile), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := embeddedOnly(dir); err == nil {
		t.Fatal("an identity held by a wallet of its own was taken")
	}
}
