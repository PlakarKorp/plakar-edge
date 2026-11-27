package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/PlakarKorp/kloset/caching"
	"github.com/PlakarKorp/kloset/caching/pebble"
	"github.com/PlakarKorp/kloset/kcontext"
	"github.com/PlakarKorp/kloset/logging"
	"github.com/PlakarKorp/pkg"
	"github.com/PlakarKorp/plaklet/connector"
	"github.com/PlakarKorp/plaklet/mtls"
	"github.com/PlakarKorp/plaklet/plugin"
	"github.com/google/uuid"
)

type proxyServer struct {
	clt        *Client
	plugins    *plugin.Registry
	backend    *pkg.FlatBackend
	sessions   map[string]*grpcSession
	sessionsMx sync.Mutex
}

type grpcSession struct {
	createdAt time.Time
	owner     string
	srvconn   net.Conn
}

func startProxy(cfg *Config, clt *Client) (func(context.Context) error, error) {
	if cfg.ProxyListenAddr == "" {
		return func(context.Context) error { return nil }, nil
	}

	prx := &proxyServer{
		clt:      clt,
		plugins:  plugin.NewRegistry(),
		sessions: make(map[string]*grpcSession),
	}

	pkgdir := cfg.plakletPkgDir()
	cachedir := cfg.plakletCacheDir()

	ktx := kcontext.NewKContext()
	ktx.CacheDir = cfg.plakletCacheDir()
	ktx.SetLogger(logging.NewLogger(os.Stderr, os.Stderr))
	ktx.SetCache(caching.NewManager(pebble.InMemoryConstructor()))

	backend, err := pkg.NewFlatBackend(ktx, pkgdir, cachedir, &pkg.FlatBackendOptions{
		LoadHook: func(m *pkg.Manifest, p *pkg.Package, pkgdir string) {
			_ = prx.plugins.RegisterPlugins(m, p, pkgdir)
		},
		UnloadHook: prx.plugins.UnregisterPlugins,
	})
	if err != nil {
		return nil, err
	}
	if err := backend.LoadAll(); err != nil {
		return nil, err
	}
	prx.backend = backend

	logger := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, req *http.Request) {
			log.Printf("proxy: %s: %s %s", req.RemoteAddr, req.Method, req.RequestURI)
			h(w, req)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /connector", logger(prx.handleConnector))
	mux.HandleFunc("GET /grpc/{token}", logger(prx.handleGrpc))

	ln, err := net.Listen("tcp", cfg.ProxyListenAddr)
	if err != nil {
		return nil, fmt.Errorf("proxy listen on %s: %w", cfg.ProxyListenAddr, err)
	}

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetHTTP2(false)

	srv := &http.Server{
		ConnState: func(conn net.Conn, state http.ConnState) {
			log.Printf("conn: %s, state: %s", conn.RemoteAddr(), state)
		},
		Handler: mux,
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cfg.ProxyCert},
			ClientAuth:   tls.RequireAnyClientCert,
			VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
				if len(rawCerts) == 0 {
					return mtls.ErrNoCertificate
				}
				cert, err := x509.ParseCertificate(rawCerts[0])
				if err != nil {
					return fmt.Errorf("parse peer certificate: %w", err)
				}
				fingerprint := mtls.Fingerprint(sha256.Sum256(cert.RawSubjectPublicKeyInfo))
				return prx.checkPeerFingerprint(fingerprint)
			},
			MinVersion: tls.VersionTLS13,
		},
		Protocols:         &protocols,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("proxy listening on %s", cfg.ProxyListenAddr)
		if err := srv.ServeTLS(ln, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("proxy server error: %v", err)
		}
	}()

	return srv.Shutdown, nil
}

func getPeerFingerprint(req *http.Request) (string, error) {
	if req.TLS == nil || len(req.TLS.PeerCertificates) == 0 {
		return "", mtls.ErrNoCertificate
	}
	cert := req.TLS.PeerCertificates[0]
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return mtls.Fingerprint(sum), nil
}

func (prx *proxyServer) checkPeerFingerprint(fingerprint string) error {
	if true {
		return nil
	}

	return mtls.ErrMismatch
}

func (prx *proxyServer) handleConnector(w http.ResponseWriter, req *http.Request) {
	caller, err := getPeerFingerprint(req)
	if err != nil {
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprintln(w, "Forbidden")
		return
	}

	var s connector.SpawnRequest
	if err := json.NewDecoder(req.Body).Decode(&s); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintln(w, "Bad request")
		return
	}

	{
		p := pkg.Package{
			Name:            s.Integration,
			Version:         s.Version,
			Architecture:    runtime.GOARCH,
			OperatingSystem: runtime.GOOS,
		}
		found, err := thePkgManager.HasPackage(p)
		if err != nil {
			log.Printf("proxy: failed to check package: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintln(w, "Internal server error")
			return
		}

		if !found {
			log.Printf("proxy: installing package %s", p.Filename())
			if err := thePkgManager.InstallPackage(req.Context(), p); err != nil {
				log.Printf("proxy: failed to install package: %v", err)
				w.WriteHeader(http.StatusInternalServerError)
				fmt.Fprintln(w, "Internal server error")
				return
			}
			if err := prx.backend.LoadAll(); err != nil {
				log.Printf("proxy: failed to reload packages: %v", err)
			}
		}
	}

	p, err := prx.plugins.GetPlugin(s.Integration, s.Version, s.Connector, s.Protocol)
	if err != nil {
		log.Printf("proxy: %s@%s %s %s: %v", s.Integration, s.Version, s.Connector, s.Protocol, err)
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprintln(w, "Bad request")
		return
	}

	child, err := p.Spawn()
	if err != nil {
		log.Printf("proxy: spawn: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprintln(w, "Internal server error")
		return
	}

	session := &grpcSession{
		createdAt: time.Now(),
		owner:     caller,
		srvconn:   child,
	}

	token := uuid.New().String()
	prx.sessionsMx.Lock()
	prx.sessions[token] = session
	prx.sessionsMx.Unlock()

	var r connector.SpawnResponse
	r.Token = token

	w.Header().Add("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(r); err != nil {
		log.Printf("proxy: %s@%s %s %s: %v", "failed to send response", err)
	}
}

func (prx *proxyServer) handleGrpc(w http.ResponseWriter, req *http.Request) {
	caller, err := getPeerFingerprint(req)
	if err != nil {
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprintln(w, "Forbidden")
		return
	}
	token := req.PathValue("token")

	prx.sessionsMx.Lock()
	session, found := prx.sessions[token]
	if found && session.owner == caller {
		delete(prx.sessions, token)
	} else {
		found = false
	}
	prx.sessionsMx.Unlock()

	if !found {
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprintln(w, "Not found")
		return
	}

	w.WriteHeader(http.StatusOK)

	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		log.Printf("proxy: failed to hijack connection: %v", err)
		session.srvconn.Close()
		return
	}

	rd, wr := session.Splice(conn, rw)
	log.Printf("proxy: session %s done: read=%d, written=%d", token, rd, wr)
}

func (s *grpcSession) Splice(other net.Conn, rw *bufio.ReadWriter) (int64, int64) {
	var read, written int64

	done := make(chan struct{}, 2)
	go func() {
		read, _ = io.Copy(other, s.srvconn)
		done <- struct{}{}
	}()
	go func() {
		w, _ := io.Copy(s.srvconn, rw)
		written, _ = io.Copy(s.srvconn, other)
		written += w
		done <- struct{}{}
	}()
	<-done
	_ = s.srvconn.Close()
	_ = other.Close()
	<-done
	return read, written
}
