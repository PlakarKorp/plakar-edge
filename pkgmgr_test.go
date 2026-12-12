package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/PlakarKorp/pkg"
)

func TestVerifyPackageUnsigned(t *testing.T) {
	p := pkg.Package{Name: "s3", Version: "v1.1.2", OperatingSystem: "linux", Architecture: "amd64"}

	tests := []struct {
		name  string
		allow string
		sig   []byte // nil: no signature file
		ok    bool
	}{
		{name: "not allowed", allow: "", sig: nil, ok: false},
		{name: "other package allowed", allow: "fs,s3@v1.1.1", sig: nil, ok: false},
		{name: "allowed by name", allow: "fs, s3", sig: nil, ok: true},
		{name: "allowed by name@version", allow: "s3@v1.1.2", sig: nil, ok: true},
		{name: "allowed by filename", allow: p.Filename(), sig: nil, ok: true},
		{name: "empty signature, not allowed", allow: "", sig: []byte{}, ok: false},
		{name: "empty signature, allowed", allow: "s3", sig: []byte{}, ok: true},
		{name: "bad signature, allowed", allow: "s3", sig: []byte("garbage"), ok: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PLAKAR_EDGE_PKG_ALLOW_UNSIGNED", tt.allow)

			cfg := Config{PkgDir: t.TempDir()}
			m, err := NewPkgManager(&cfg, nil)
			if err != nil {
				t.Fatalf("NewPkgManager: %v", err)
			}

			ptar := filepath.Join(cfg.plakletPkgDir(), p.Filename())
			if err := os.WriteFile(ptar, []byte("PTARBYTES"), 0o644); err != nil {
				t.Fatal(err)
			}
			if tt.sig != nil {
				if err := os.WriteFile(ptar+pkg.SignatureSuffix, tt.sig, 0o644); err != nil {
					t.Fatal(err)
				}
			}

			err = m.VerifyPackage(p)
			if tt.ok && err != nil {
				t.Fatalf("VerifyPackage: %v, want nil", err)
			}
			if !tt.ok && !errors.Is(err, pkg.ErrUnverified) {
				t.Fatalf("VerifyPackage: %v, want %v", err, pkg.ErrUnverified)
			}
		})
	}
}

// At startup an unsigned package is kept, and its signature is fetched unless
// the package is allowed unsigned.
func TestNewPkgManagerUnsigned(t *testing.T) {
	p := pkg.Package{Name: "s3", Version: "v1.1.2", OperatingSystem: "linux", Architecture: "amd64"}

	tests := []struct {
		name  string
		allow string
		fetch bool
	}{
		{name: "not allowed", allow: "fs", fetch: true},
		{name: "allowed", allow: "s3", fetch: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PLAKAR_EDGE_PKG_ALLOW_UNSIGNED", tt.allow)

			var fetched atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/signature") {
					fetched.Store(true)
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			defer srv.Close()

			cfg := Config{PkgDir: t.TempDir()}
			ptar := filepath.Join(cfg.plakletPkgDir(), p.Filename())
			if err := os.MkdirAll(filepath.Dir(ptar), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(ptar, []byte("PTARBYTES"), 0o644); err != nil {
				t.Fatal(err)
			}

			// Already extracted, so loading does not need a real ptar.
			extracted := filepath.Join(cfg.plakletCacheDir(), strings.TrimSuffix(p.Filename(), ".ptar"))
			if err := os.MkdirAll(extracted, 0o755); err != nil {
				t.Fatal(err)
			}
			manifest := "name: s3\nconnectors:\n  - type: importer\n    protocols: [s3]\n    executable: \"true\"\n"
			if err := os.WriteFile(filepath.Join(extracted, "manifest.yaml"), []byte(manifest), 0o644); err != nil {
				t.Fatal(err)
			}

			if _, err := NewPkgManager(&cfg, NewClient(srv.URL)); err != nil {
				t.Fatalf("NewPkgManager: %v", err)
			}

			if _, err := os.Stat(ptar); err != nil {
				t.Errorf("unsigned package %s was not kept: %v", p.Filename(), err)
			}
			if got := fetched.Load(); got != tt.fetch {
				t.Errorf("signature fetched = %v, want %v", got, tt.fetch)
			}
		})
	}
}

// InstallPackage rejects a package before loading it when its signature is
// missing and not allowed, or present and bad.
func TestInstallPackageRejects(t *testing.T) {
	p := pkg.Package{Name: "s3", Version: "v1.1.2", OperatingSystem: "linux", Architecture: "amd64"}

	tests := []struct {
		name  string
		allow string
		sig   []byte // nil: the signature is not found
		want  error
	}{
		{name: "unsigned, not allowed", allow: "fs", sig: nil},
		{name: "empty signature, not allowed", allow: "fs", sig: []byte{}, want: pkg.ErrUnverified},
		{name: "bad signature, allowed", allow: "s3", sig: []byte("garbage"), want: pkg.ErrUnverified},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PLAKAR_EDGE_PKG_ALLOW_UNSIGNED", tt.allow)

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/signature") {
					_, _ = w.Write([]byte("PTARBYTES"))
					return
				}
				if tt.sig == nil {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				_, _ = w.Write(tt.sig)
			}))
			defer srv.Close()

			cfg := Config{PkgDir: t.TempDir()}
			m, err := NewPkgManager(&cfg, NewClient(srv.URL))
			if err != nil {
				t.Fatalf("NewPkgManager: %v", err)
			}

			err = m.InstallPackage(context.Background(), p)
			if err == nil {
				t.Fatal("InstallPackage: nil, want an error")
			}
			if tt.want != nil && !errors.Is(err, tt.want) {
				t.Fatalf("InstallPackage: %v, want %v", err, tt.want)
			}

			if found, err := m.HasPackage(p); err != nil || found {
				t.Errorf("HasPackage = %v, %v; want false, nil", found, err)
			}
		})
	}
}
