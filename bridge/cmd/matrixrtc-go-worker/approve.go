//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"

	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/focus"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/prepared"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/trust"
	"go.mau.fi/util/dbutil"
)

type approvalSeed struct {
	User   string `json:"user_id"`
	Device string `json:"device_id"`
	Master string `json:"approved_master_key"`
}

type approvalPlan struct {
	Revision        uint64                  `json:"revision"`
	Devices         []approvalSeed          `json:"devices"`
	Routes          []allowedRoute          `json:"routes"`
	OwnerCandidates []allowedRoute          `json:"owner_candidates,omitempty"`
	CallLinks       []allowedCallLink       `json:"call_links,omitempty"`
	GroupPublishers []allowedGroupPublisher `json:"group_publishers,omitempty"`
}

func readApprovalPlan(path string) (approvalPlan, error) {
	raw, e := readPrivateFile(path, 8<<20)
	if e != nil {
		return approvalPlan{}, e
	}
	defer clear(raw)
	var plan approvalPlan
	if strictjson.Decode(raw, &plan, true) != nil || plan.Revision == 0 || len(plan.Devices) == 0 || len(plan.Devices) > 1024 ||
		len(plan.Routes)+len(plan.CallLinks) == 0 || len(plan.Routes)+len(plan.OwnerCandidates) > 2048 || len(plan.CallLinks) > 256 || len(plan.GroupPublishers) > 4096 {
		return approvalPlan{}, errConfig
	}
	return plan, nil
}

type exactDeviceQuery func(context.Context, map[string]string) ([]byte, error)

func previewApprovalPlan(c config, plan approvalPlan) (policyDocument, config, error) {
	if plan.Revision == 0 || len(plan.Devices) == 0 || len(plan.Devices) > 1024 || len(plan.Routes)+len(plan.CallLinks) == 0 ||
		len(plan.Routes) > 2048 || len(plan.CallLinks) > 256 || len(plan.GroupPublishers) > 4096 {
		return policyDocument{}, config{}, errConfig
	}
	candidate := policyDocument{Revision: plan.Revision, Routes: plan.Routes, CallLinks: plan.CallLinks, GroupPublishers: plan.GroupPublishers}
	seen := map[[2]string]string{}
	for _, pin := range plan.Devices {
		k := [2]string{pin.User, pin.Device}
		master, e := base64.RawStdEncoding.Strict().DecodeString(pin.Master)
		if e != nil || len(master) != 32 || pin.User == "" || pin.Device == "" || pin.Device == "*" || seen[k] != "" {
			return policyDocument{}, config{}, errConfig
		}
		seen[k] = pin.Master
		// Preflight the local shape and route coverage before any query
		// with a placeholder. The document is never published before all
		// actual signatures have been independently checked below.
		candidate.Devices = append(candidate.Devices, trustEntry{User: pin.User, Device: pin.Device, Master: pin.Master,
			Signed: json.RawMessage("{}"), OwnerCrossSigned: true})
	}
	stage, e := json.Marshal(candidate)
	if e != nil {
		return policyDocument{}, config{}, errConfig
	}
	model, e := parseInstalledPolicy(stage)
	if e != nil {
		return policyDocument{}, config{}, errConfig
	}
	preview, e := prospectiveEnabledConfig(c, model)
	if e != nil {
		return policyDocument{}, config{}, e
	}
	return candidate, preview, nil
}

func compileApprovalPlan(ctx context.Context, c config, plan approvalPlan, query exactDeviceQuery) ([]byte, error) {
	if ctx == nil || ctx.Err() != nil || query == nil || len(plan.OwnerCandidates) != 0 {
		return nil, errConfig
	}
	candidate, preview, e := previewApprovalPlan(c, plan)
	if e != nil {
		return nil, e
	}
	// Same-user devices deliberately occupy separate requests so each
	// endpoint receives one exact user/device pair per selector entry.
	type batch struct {
		query map[string]string
		index []int
	}
	var batches []batch
	for i, p := range plan.Devices {
		at := -1
		for k, b := range batches {
			if len(b.query) < 33 && b.query[p.User] == "" {
				at = k
				break
			}
		}
		if at < 0 {
			at = len(batches)
			batches = append(batches, batch{query: make(map[string]string)})
		}
		batches[at].query[p.User] = p.Device
		batches[at].index = append(batches[at].index, i)
	}
	for _, b := range batches {
		raw, e := query(ctx, b.query)
		if e != nil || ctx.Err() != nil {
			return nil, errors.Join(errConfig, e, ctx.Err())
		}
		for _, i := range b.index {
			pin := plan.Devices[i]
			record, _, e := trust.RecordOwnerSignedWithPinnedMaster(raw, pin.User, pin.Device, pin.Master)
			if e != nil {
				return nil, errors.Join(errConfig, e)
			}
			candidate.Devices[i].Signed = record.SignedDevice
		}
	}
	data, e := json.Marshal(candidate)
	if e != nil || len(data) > 8<<20 {
		return nil, errConfig
	}
	model, e := parseInstalledPolicy(data)
	if e != nil || verifyCutoverCoverage(preview, model) != nil {
		return nil, errConfig
	}
	return data, nil
}

// prepareApprovalPolicy uses an already cross-signed, locally ready Go
// profile as the read-only Matrix query identity. Only an explicit plan's
// pre-approved master pins can become the resulting public trust records.
func prepareApprovalPolicy(ctx context.Context, c config, d deviceConfig, plan approvalPlan) error {
	if !absentFile(c.ApprovalFile) {
		return errConfig
	}
	data, e := newApprovalPolicy(ctx, c, d, plan)
	if e != nil {
		return e
	}
	if e = privateDir(filepath.Dir(c.ApprovalFile), false); e != nil {
		return e
	}
	return durablePrivateCreate(c.ApprovalFile, data)
}

func newApprovalPolicy(ctx context.Context, c config, d deviceConfig, plan approvalPlan) ([]byte, error) {
	return withApprovedDeviceQuery(ctx, c, d, func(query exactDeviceQuery) ([]byte, error) {
		return compileApprovalPlan(ctx, c, plan, query)
	})
}

func withApprovedDeviceQuery(ctx context.Context, c config, d deviceConfig, use func(exactDeviceQuery) ([]byte, error)) ([]byte, error) {
	if use == nil || ctx == nil || ctx.Err() != nil || privateDir(c.StateDir, false) != nil {
		return nil, errConfig
	}
	lease, e := openStateLease(c.StateDir)
	if e != nil {
		return nil, e
	}
	defer lease.Close()
	dir := deviceDirectory(c.StateDir, d)
	if privateDir(dir, false) != nil || bindDeviceDirectory(dir, d, false) != nil {
		return nil, errConfig
	}
	path, e := secureDBPath(dir, false)
	if e != nil {
		return nil, e
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_query_only=1&_busy_timeout=1000"}
	raw, e := sql.Open("sqlite3", dsn.String())
	if e != nil {
		return nil, errConfig
	}
	defer raw.Close()
	raw.SetMaxOpenConns(1)
	db, e := dbutil.NewWithDB(raw, "sqlite3")
	if e != nil {
		return nil, errConfig
	}
	auth, cfg, release, e := openEnrollmentInputs(c, d, lease, db)
	if e != nil {
		return nil, e
	}
	defer release()
	profile, e := prepared.OpenDeviceProfile(ctx, auth, cfg)
	if e != nil {
		return nil, e
	}
	defer profile.Close()
	data, e := use(func(ctx context.Context, peers map[string]string) ([]byte, error) {
		return queryApprovedDeviceKeys(ctx, auth, profile, peers)
	})
	if e != nil || ctx.Err() != nil || !profile.Live() {
		return nil, errConfig
	}
	return data, nil
}

func queryApprovedDeviceKeys(ctx context.Context, auth *focus.Authorization, p *prepared.GoDeviceProfile, peers map[string]string) ([]byte, error) {
	return auth.QueryExactDeviceKeys(ctx, peers, p.Live)
}
