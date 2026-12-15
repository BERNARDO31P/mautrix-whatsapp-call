//go:build linux && goolm && livekit_pinned && liveopus && cgo

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"regexp"
	"strings"
)

var immutableImageID = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
var legacyServices = [...]string{connectorName, nativeWorkerName, nativeProvisionerName}

type legacyImagePin struct {
	Service string `json:"service"`
	ImageID string `json:"image_id"`
	Tag     string `json:"local_tag"`
}

func rollbackImageTag(project, image string) string {
	return "mautrix-whatsapp-call-rollback:" + fullDigest([]byte(project))[:12] + "-" + strings.TrimPrefix(image, "sha256:")
}

func (d *dockerCutoverDriver) resolveImageID(ctx context.Context, kind, name, field string) (string, error) {
	raw, err := d.run(ctx, []string{kind, "inspect", "--format", field, name})
	if err != nil || !immutableImageID.MatchString(strings.TrimSpace(string(raw))) {
		return "", errConfig
	}
	return strings.TrimSpace(string(raw)), nil
}

func (d *dockerCutoverDriver) rollbackImageDocument(pins []legacyImagePin) ([]byte, error) {
	if len(pins) != len(legacyServices) {
		return nil, errConfig
	}
	services := make(map[string]map[string]string, len(pins))
	for i, p := range pins {
		if p.Service != legacyServices[i] || !immutableImageID.MatchString(p.ImageID) ||
			p.Tag != rollbackImageTag(d.p.Project, p.ImageID) {
			return nil, errConfig
		}
		services[p.Service] = map[string]string{"image": p.Tag, "pull_policy": "never"}
	}
	return json.Marshal(map[string]any{"services": services})
}

func (d *dockerCutoverDriver) rollbackImagePath() string {
	return filepath.Join(d.overlay.ConfigDir, "native-rollback-images.json")
}

// Pin what is actually running, not what the base file's mutable tag happens
// to resolve to. No running service is changed, and we never retag an existing
// name which resolves to a different image.
func (d *dockerCutoverDriver) pinLegacyImages(ctx context.Context) error {
	pins := make([]legacyImagePin, 0, len(legacyServices))
	for _, s := range legacyServices {
		container, err := d.runningContainer(ctx, false, s)
		if err != nil || container == "" {
			return errConfig
		}
		image, err := d.resolveImageID(ctx, "container", container, "{{.Image}}")
		if err != nil {
			return err
		}
		if s == connectorName && d.overlay.Detached != nil && image != d.overlay.Detached.ImageID {
			return errConfig
		}
		tag := rollbackImageTag(d.p.Project, image)
		raw, inspectErr := d.run(ctx, []string{"image", "inspect", "--format", "{{.Id}}", tag})
		if inspectErr == nil {
			if strings.TrimSpace(string(raw)) != image {
				return errConfig
			}
		} else {
			// Query the daemon's immutable source before adding a unique
			// name. No pull, build or service restart is involved.
			if id, e := d.resolveImageID(ctx, "image", image, "{{.Id}}"); e != nil || id != image {
				return errConfig
			}
			if _, e := d.run(ctx, []string{"image", "tag", image, tag}); e != nil {
				return e
			}
		}
		if id, e := d.resolveImageID(ctx, "image", tag, "{{.Id}}"); e != nil || id != image {
			return errConfig
		}
		// Detect a recreating service during preparation.
		if again, e := d.runningContainer(ctx, false, s); e != nil || again != container {
			return errConfig
		}
		pins = append(pins, legacyImagePin{Service: s, ImageID: image, Tag: tag})
	}
	document, err := d.rollbackImageDocument(pins)
	if err != nil {
		return err
	}
	path := d.rollbackImagePath()
	if existing, e := readPrivateFile(path, 64<<10); e == nil {
		if !bytes.Equal(existing, document) {
			return errConfig
		}
	} else if !absentFile(path) || durablePrivateCreate(path, document) != nil {
		return errConfig
	}
	d.receipt.Images = pins
	d.receipt.RollbackSHA = fullDigest(document)
	return nil
}

func (d *dockerCutoverDriver) verifiedRollbackInvoker(ctx context.Context) (func(...string) ([]byte, error), error) {
	// Previously prepared receipts can still roll back as they did before;
	// an unpinned old receipt is not upgraded into proof after the fact.
	if d.receipt.Version == 1 && len(d.receipt.Images) == 0 && d.receipt.RollbackSHA == "" {
		return func(tail ...string) ([]byte, error) { return d.compose(ctx, false, tail...) }, nil
	}
	if d.receipt.Version != 2 {
		return nil, errConfig
	}
	want, e := d.rollbackImageDocument(d.receipt.Images)
	path := d.rollbackImagePath()
	raw, err := readPrivateFile(path, 64<<10)
	if e != nil || err != nil || !bytes.Equal(want, raw) || fullDigest(raw) != d.receipt.RollbackSHA {
		return nil, errConfig
	}
	for _, pin := range d.receipt.Images {
		id, e := d.resolveImageID(ctx, "image", pin.Tag, "{{.Id}}")
		if e != nil || id != pin.ImageID {
			return nil, errConfig
		}
	}
	return func(tail ...string) ([]byte, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Use the immutable pins only with the exact Compose project.
		return d.compose(ctx, false, append([]string{"-f", path}, tail...)...)
	}, nil
}

// Check that a successful Compose command actually started the pinned image
// for all services written in a v2 journal.
func (d *dockerCutoverDriver) verifyLegacyImagesRunning(ctx context.Context) error {
	if d.receipt.Version == 1 {
		return nil
	}
	for _, pin := range d.receipt.Images {
		c, err := d.runningContainer(ctx, false, pin.Service)
		if err != nil || c == "" {
			return errConfig
		}
		id, e := d.resolveImageID(ctx, "container", c, "{{.Image}}")
		if e != nil || id != pin.ImageID {
			return errConfig
		}
	}
	return nil
}
