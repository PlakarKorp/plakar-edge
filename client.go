package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/PlakarKorp/pkg"
	"github.com/PlakarKorp/plaklet"
	"github.com/google/uuid"
)

// HTTPError is returned by the client when the control plane replies with a 4xx
// or 5xx. Status lets callers classify the failure — e.g. a 4xx enrollment
// rejection (fatal) versus a 5xx (transient, worth retrying).
type HTTPError struct {
	Status int
	msg    string
}

func (e *HTTPError) Error() string { return e.msg }

// Client talks to the plakman edge API. It is deliberately tiny and stdlib-only.
type Client struct {
	baseURL string
	token   string // per-edge bearer token; empty until enrolled
	http    *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{},
	}
}

func (c *Client) SetToken(token string) { c.token = token }

// Enroll trades the enrollment key for a per-edge identity + token.
func (c *Client) Enroll(ctx context.Context, req EnrollRequest) (*EnrollResponse, error) {
	var resp EnrollResponse
	if _, err := c.doStatus(ctx, http.MethodPost, "/api/v1/edge/enroll", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// EnrollIntoPool trades an edge pool's enrollment key for a per-edge identity +
// token; the edge joins that pool.
func (c *Client) EnrollIntoPool(ctx context.Context, req PoolEnrollRequest) (*EnrollResponse, error) {
	var resp EnrollResponse
	if _, err := c.doStatus(ctx, http.MethodPost, "/api/v1/edge/pools/enroll", req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// Poll long-polls for the next work item. Returns (nil, nil) on 204 (no work).
// The control plane blocks the request server-side; we set a client timeout a
// little longer than the expected server hold.
func (c *Client) Poll(ctx context.Context, hold time.Duration, req PollRequest) (*WorkItem, error) {
	ctx, cancel := context.WithTimeout(ctx, hold+30*time.Second)
	defer cancel()

	var item WorkItem
	status, err := c.doStatus(ctx, http.MethodPost, "/api/v1/edge/poll", req, &item)
	if err != nil {
		return nil, err
	}
	if status == http.StatusNoContent {
		return nil, nil
	}
	return &item, nil
}

// Reply posts one reply for a work item back to the control plane.
func (c *Client) Reply(ctx context.Context, workID uuid.UUID, reply plaklet.ExecReply) error {
	path := fmt.Sprintf("/api/v1/edge/%s/reply", workID)
	_, err := c.doStatus(ctx, http.MethodPost, path, reply, nil)
	return err
}

// FetchPackage downloads a connector package for the given name/version and the
// edge's own platform, through the control-plane proxy, and writes it to dst.
// The edge is assumed to have no network access beyond the control plane.
func (c *Client) FetchPackage(ctx context.Context, p *pkg.Package, signature bool, dst string) error {
	suffix := ""
	if signature {
		suffix = "/signature"
	}
	path := fmt.Sprintf("/api/v1/edge/packages/%s/%s%s?os=%s&arch=%s",
		url.PathEscape(p.Name), url.PathEscape(p.Version), suffix, url.QueryEscape(p.OperatingSystem),
		url.QueryEscape(p.Architecture))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return &HTTPError{
			Status: resp.StatusCode,
			msg:    fmt.Sprintf("fetch package %s@%s: %s: %s", p.Name, p.Version, resp.Status, strings.TrimSpace(string(msg))),
		}
	}

	f, err := os.CreateTemp(filepath.Dir(dst), fmt.Sprintf(".%s-part-*", p.Name))
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		f.Close()
		os.Remove(f.Name())
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return err
	}

	// Old version of PCP don't have the signature route and will mistakenly send a 200 with http content.
	// Fake a 404 if so.
	if signature {
		MARKER := []byte("<!doctype html>")
		rd, err := os.Open(f.Name())
		if err != nil {
			os.Remove(f.Name())
			return err
		}
		buf := make([]byte, len(MARKER))
		_, err = io.ReadFull(rd, buf)
		rd.Close()
		if err != nil {
			os.Remove(f.Name())
			return err
		}
		if bytes.Equal(buf, MARKER) {
			os.Remove(f.Name())
			return &HTTPError{
				Status: http.StatusNotFound,
				msg:    "signature not found",
			}
		}
	}

	if err := os.Rename(f.Name(), dst); err != nil {
		os.Remove(f.Name())
		return err
	}
	return nil
}

func (c *Client) doStatus(ctx context.Context, method, path string, body, out any) (int, error) {
	var rd io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rd = bytes.NewReader(buf)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rd)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return resp.StatusCode, &HTTPError{
			Status: resp.StatusCode,
			msg:    fmt.Sprintf("%s %s: %s: %s", method, path, resp.Status, strings.TrimSpace(string(msg))),
		}
	}

	if out != nil && resp.StatusCode != http.StatusNoContent {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil && err != io.EOF {
			return resp.StatusCode, fmt.Errorf("decode %s response: %w", path, err)
		}
	}
	return resp.StatusCode, nil
}
