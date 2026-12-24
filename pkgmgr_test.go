package main

import (
	"bytes"
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	fsimporter "github.com/PlakarKorp/integrations/fs/importer"
	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/connectors"
	"github.com/PlakarKorp/kloset/connectors/storage"
	"github.com/PlakarKorp/kloset/hashing"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/kloset/objects"
	"github.com/PlakarKorp/kloset/repository"
	"github.com/PlakarKorp/kloset/resources"
	"github.com/PlakarKorp/kloset/snapshot"
	"github.com/PlakarKorp/kloset/versioning"
	"github.com/PlakarKorp/pkg"
)

// buildTestPackage returns the bytes of a minimal installable package.
func buildTestPackage(t *testing.T, name string) []byte {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("build package: %v", err)
		}
	}

	src := t.TempDir()
	manifest := "name: " + name + `
connectors:
  - type: storage
    executable: plugin
    protocols: [` + name + `]
`
	must(os.WriteFile(filepath.Join(src, "manifest.yaml"), []byte(manifest), 0644))
	must(os.WriteFile(filepath.Join(src, "plugin"), []byte("#!/bin/sh\n"), 0755))

	kctx := kcontext.NewKContext()
	kctx.CacheDir = t.TempDir()
	kctx.MaxConcurrency = 1
	kctx.SetLogger(logging.NewLogger(io.Discard, io.Discard))
	kctx.SetCache(caching.NewManager(pebble.InMemoryConstructor()))
	defer kctx.Close()

	conf := storage.NewConfiguration()
	conf.Encryption = nil
	conf.Packfile.MaxSize = math.MaxUint64
	raw, err := conf.ToBytes()
	must(err)
	rd, err := storage.Serialize(hashing.GetHasher(storage.DEFAULT_HASHING_ALGORITHM),
		resources.RT_CONFIG, versioning.GetCurrentVersion(resources.RT_CONFIG), bytes.NewReader(raw))
	must(err)
	wrapped, err := io.ReadAll(rd)
	must(err)

	out := filepath.Join(t.TempDir(), "out.ptar")
	st, err := storage.Create(kctx, map[string]string{"location": "ptar://" + out}, wrapped)
	must(err)
	repo, err := repository.New(kctx, nil, st, wrapped)
	must(err)

	imp, err := fsimporter.NewFSImporter(kctx, &connectors.Options{MaxConcurrency: 1}, "fs",
		map[string]string{"location": "fs://" + src})
	must(err)
	source, err := snapshot.NewSource(kctx, imp)
	must(err)

	snap, err := snapshot.Create(repo, repository.PtarType, "", objects.NilMac,
		&snapshot.BuilderOptions{NoCheckpoint: true})
	must(err)
	defer snap.Close()
	must(snap.Backup(source))
	must(snap.Commit())
	must(st.Close(kctx))

	b, err := os.ReadFile(out)
	must(err)
	return b
}

// Tasks needing the same missing package install it at the same time. Each one
// must find it usable once its own install returns, and it is fetched once.
func TestInstallPackageConcurrent(t *testing.T) {
	ptar := buildTestPackage(t, "demo")

	var fetches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/signature") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fetches.Add(1)
		_, _ = w.Write(ptar)
	}))
	defer srv.Close()

	cfg := &Config{PkgDir: t.TempDir()}
	m, err := NewPkgManager(cfg, NewClient(srv.URL))
	if err != nil {
		t.Fatalf("NewPkgManager: %v", err)
	}

	p := pkg.Package{Name: "demo", Version: "v1.0.0", OperatingSystem: runtime.GOOS, Architecture: runtime.GOARCH}
	manifest := filepath.Join(cfg.plakletCacheDir(), strings.TrimSuffix(p.Filename(), ".ptar"), "manifest.yaml")

	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			<-start
			if err := m.InstallPackage(context.Background(), p); err != nil {
				t.Errorf("InstallPackage: %v", err)
				return
			}
			if found, err := m.HasPackage(p); err != nil || !found {
				t.Errorf("HasPackage after install = %v, %v, want true", found, err)
			}
			if _, err := os.Stat(manifest); err != nil {
				t.Errorf("extracted package: %v", err)
			}
		})
	}
	close(start)
	wg.Wait()

	if n := fetches.Load(); n != 1 {
		t.Errorf("package fetched %d times, want 1", n)
	}
}
