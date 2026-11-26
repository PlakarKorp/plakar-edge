package main

import (
	"github.com/PlakarKorp/go-sysinfo"
	"github.com/PlakarKorp/plaklet"
	"github.com/google/uuid"
)

// This file duplicates the wire contracts plakar-edge speaks, so the daemon has
// no dependency on plakman-internal packages.
//
// SOURCE OF TRUTH — keep the JSON shapes in sync with the plakman control plane:
//   - edge API:  github.com/PlakarKorp/plakman api/v1/contract/edge.go
//   - the plaklet stdin/stdout protocol: github.com/PlakarKorp/plakman executor
//     (ExecPayload, ExecReply, executor/contract.Configuration)

// ---- Edge <-> control plane API ----

// EdgeProtocolVersion is the wire protocol version this edge speaks. It must
// match plakman's contract.EdgeProtocolVersion for the control plane to dispatch
// work; it is bumped only when the WorkItem/Reply/Configuration or plaklet
// ExecPayload/ExecReply shapes change. Keep in sync with plakman.
const EdgeProtocolVersion = 3

type EdgeInfo struct {
	Version      string            `json:"version"`
	Hostname     string            `json:"hostname"`
	SystemInfo   SystemInfo        `json:"system_info"`
	Tags         []string          `json:"tags,omitempty"`
	Capabilities map[string]string `json:"capabilities,omitempty"`
}

type EnrollRequest struct {
	OrganizationID  uuid.UUID  `json:"organization_id"  validate:"required,uuid"`
	EnrollmentKey   string     `json:"enrollment_key"   validate:"required,not_empty"`
	Name            string     `json:"name"             validate:"required,not_empty"`
	Hostname        string     `json:"hostname"`
	ProtocolVersion int        `json:"protocol_version"`
	EdgeVersion     string     `json:"edge_version"`
	SystemInfo      SystemInfo `json:"system_info"`
}

type PoolEnrollRequest struct {
	EnrollmentKey   string     `json:"enrollment_key"   validate:"required,not_empty"`
	Name            string     `json:"name"             validate:"required,not_empty"`
	Hostname        string     `json:"hostname"`
	ProtocolVersion int        `json:"protocol_version"`
	EdgeVersion     string     `json:"edge_version"`
	SystemInfo      SystemInfo `json:"system_info"`
}

type EnrollResponse struct {
	EdgeId          uuid.UUID `json:"edge_id"`
	Token           string    `json:"token"`
	ProtocolVersion int       `json:"protocol_version"`
	Supported       bool      `json:"supported"`
}

type PollRequest struct {
	ProtocolVersion int `json:"protocol_version"`

	SysInfo sysinfo.Info `json:"sysinfo"`
	Edge    EdgeInfo     `json:"edge"`

	Roles struct {
		Executor struct {
			Enabled     bool        `json:"enabled"`
			NumSlots    int         `json:"num_slots"`
			Slots       int         `json:"slots"`
			RunningJobs []uuid.UUID `json:"jobs"`
		} `json:"executor,omitzero"`

		Proxy struct {
			Enabled     bool     `json:"enabled"`
			Fingerprint string   `json:"fingerprint"`
			Endpoints   []string `json:"endpoints"`
		} `json:"proxy,omitzero"`
	} `json:"roles,omitzero"`
}

type EdgePollResponseType string

const (
	PollIdle         EdgePollResponseType = "idle"
	PollEdgeSettings EdgePollResponseType = "edge_settings"
	PollWorkItem     EdgePollResponseType = "work_item"
)

type EdgePollResponse struct {
	ProtocolVersion int                  `json:"protocol_version"`
	Capabilities    map[string]string    `json:"capabilities"`
	Type            EdgePollResponseType `json:"type"`

	EdgeSettings map[string]string `json:"edge_settings,omitempty"`
	WorkItem     WorkItem          `json:"work_item,omitzero"`
}

type WorkItem struct {
	WorkId     uuid.UUID              `json:"work_id"`
	Op         string                 `json:"op"`
	TaskConfig map[string]string      `json:"task_config"`
	Source     *plaklet.Configuration `json:"source"`
	Target     *plaklet.Configuration `json:"target"`
}
