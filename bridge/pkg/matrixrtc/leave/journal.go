// Package leave holds the durable intent for one legacy MatrixRTC state
// membership. It is a candidate port; the live worker's identity and slot
// locks must be held by the caller while using this journal.
package leave

import (
	"go.mau.fi/mautrix-whatsapp/pkg/matrixrtc/strictjson"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"

	"maunium.net/go/mautrix/crypto/canonicaljson"
)

const (
	markers      = "legacy-membership-ownership"
	operations   = "delayed-membership-operations"
	publications = "legacy-membership-publications"
	maxFile      = 8 * 1024
	maxFiles     = 1024
)

var ErrUnsettled = errors.New("legacy membership ownership remains unsettled")
var ErrIdentityLease = errors.New("legacy membership journal requires the active device owner lease")

type Owner struct {
	Room   string `json:"room_id"`
	Slot   string `json:"slot_id"`
	Member string `json:"member_id"`
	User   string `json:"user_id"`
	Device string `json:"device_id"`
}

func (o Owner) valid() bool {
	return len(o.Room) > 1 && len(o.Room) <= 512 && strings.HasPrefix(o.Room, "!") &&
		len(o.User) > 1 && len(o.User) <= 512 && strings.HasPrefix(o.User, "@") &&
		o.Device != "" && len(o.Device) <= 255 && o.Member == o.User+":"+o.Device &&
		strings.HasPrefix(o.Slot, "m.call#") && len(o.Slot) > len("m.call#") && len(o.Slot) <= 256
}

func (o Owner) StateKey() string {
	call := strings.TrimPrefix(o.Slot, "m.call#")
	if call == "room" || call == "ROOM" {
		call = ""
	}
	return "_" + o.User + "_" + o.Device + "_m.call" + call
}

type Operation struct {
	Token string `json:"token"`
	Owner
}

type Record struct {
	Operation Operation `json:"operation"`
	DelayID   *string   `json:"delay_id"`
}

type Journal struct {
	mu        sync.Mutex
	root      *os.Root
	leaseLive func() bool
}

// Open anchors all I/O to an already prepared private device directory. The
// lease predicate must be coupled to the existing cross-process identity
// lock; it is not a replacement for that lock.
func Open(deviceDir string, leaseLive func() bool) (*Journal, error) {
	if leaseLive == nil || !leaseLive() {
		return nil, ErrIdentityLease
	}
	original, err := os.Lstat(deviceDir)
	if err != nil || !privateDirectory(original) {
		return nil, errors.New("device journal directory is not private")
	}
	root, err := os.OpenRoot(deviceDir)
	if err != nil {
		return nil, err
	}
	j := &Journal{root: root, leaseLive: leaseLive}
	success := false
	defer func() {
		if !success {
			_ = root.Close()
		}
	}()
	mounted, err := root.Stat(".")
	if err != nil || !os.SameFile(original, mounted) {
		return nil, errors.New("device journal directory changed")
	}
	for _, d := range []string{markers, operations, publications} {
		err := root.Mkdir(d, 0700)
		if err != nil && !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		info, err := root.Lstat(d)
		if err != nil || !privateDirectory(info) {
			return nil, errors.New("unsafe journal subdirectory")
		}
	}
	if err := j.syncDir("."); err != nil {
		return nil, err
	}
	success = true
	return j, nil
}

func privateDirectory(info os.FileInfo) bool {
	return info != nil && info.IsDir() && info.Mode().Perm()&0077 == 0
}

func (j *Journal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.root == nil {
		return nil
	}
	err := j.root.Close()
	j.root = nil
	return err
}

func (j *Journal) check() error {
	if j.root == nil || !j.leaseLive() {
		return ErrIdentityLease
	}
	for _, d := range []string{markers, operations, publications} {
		info, err := j.root.Lstat(d)
		if err != nil || !privateDirectory(info) {
			return ErrUnsettled
		}
	}
	return nil
}

func marker(o Owner) (string, []byte, error) {
	if !o.valid() {
		return "", nil, ErrUnsettled
	}
	data, err := canonicaljson.Marshal([]string{o.Room, o.StateKey()})
	if err != nil {
		return "", nil, ErrUnsettled
	}
	sum := sha256.Sum256(data)
	return markers + "/" + hex.EncodeToString(sum[:]), data, nil
}

func opPath(o Operation) (string, error) {
	if !o.Owner.valid() || len(o.Token) != 32 || strings.IndexFunc(o.Token, func(c rune) bool { return !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') }) != -1 {
		return "", ErrUnsettled
	}
	return operations + "/" + o.Token, nil
}

func validDelayID(id string) bool {
	return id != "" && len(id) <= 1024 && strings.IndexFunc(id, func(c rune) bool { return c <= 32 || c == 127 }) == -1
}

func (j *Journal) syncDir(directory string) error {
	f, err := j.root.Open(directory)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (j *Journal) fresh(path string, content []byte) error {
	if len(content) > maxFile {
		return ErrUnsettled
	}
	f, err := j.root.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(content); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	return errors.Join(err, closeErr)
}

func (j *Journal) read(path string) ([]byte, error) {
	info, err := j.root.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > maxFile {
		return nil, ErrUnsettled
	}
	f, err := j.root.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) {
		return nil, ErrUnsettled
	}
	body, err := io.ReadAll(io.LimitReader(f, maxFile+1))
	if len(body) > maxFile {
		return nil, ErrUnsettled
	}
	return body, err
}

func (j *Journal) owns(o Owner) error {
	name, want, err := marker(o)
	if err != nil {
		return err
	}
	got, err := j.read(name)
	if err != nil || !bytes.Equal(got, want) {
		return ErrUnsettled
	}
	return nil
}

func sameRoomKey(a, b Owner) bool { return a.Room == b.Room && a.StateKey() == b.StateKey() }

func (j *Journal) readRecord(name string) (Record, error) {
	path := operations + "/" + name
	body, err := j.read(path)
	if err != nil {
		return Record{}, err
	}
	var r Record
	if strictjson.Decode(body, &r, true) != nil {
		return Record{}, ErrUnsettled
	}
	canonical, err := opPath(r.Operation)
	if err != nil || path != canonical && path != canonical+".identified" || r.DelayID != nil && !validDelayID(*r.DelayID) {
		return Record{}, ErrUnsettled
	}
	return r, nil
}

func (j *Journal) records(o Owner) (map[string]recordPair, error) {
	dir, err := j.root.Open(operations)
	if err != nil {
		return nil, err
	}
	entries, err := dir.ReadDir(maxFiles + 1)
	closeErr := dir.Close()
	if err != nil && !errors.Is(err, io.EOF) || closeErr != nil || len(entries) > maxFiles {
		return nil, ErrUnsettled
	}
	out := make(map[string]recordPair)
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			return nil, ErrUnsettled
		}
		name := entry.Name()
		record, err := j.readRecord(name)
		if err != nil {
			return nil, err
		}
		if !sameRoomKey(record.Operation.Owner, o) {
			continue
		}
		pair := out[record.Operation.Token]
		if strings.HasSuffix(name, ".identified") {
			pair.temp = &record
		} else {
			pair.base = &record
		}
		out[record.Operation.Token] = pair
	}
	return out, nil
}

type recordPair struct{ base, temp *Record }

func (j *Journal) Claim(o Owner) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return err
	}
	pairs, err := j.records(o)
	if err != nil {
		return err
	}
	if len(pairs) != 0 {
		return ErrUnsettled
	}
	path, body, err := marker(o)
	if err != nil {
		return err
	}
	if err = j.fresh(path, body); err != nil {
		return err
	}
	return j.syncDir(markers)
}

func (j *Journal) begin(o Owner) (Operation, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return Operation{}, err
	}
	if err := j.owns(o); err != nil {
		return Operation{}, err
	}
	records, err := j.records(o)
	if err != nil {
		return Operation{}, err
	}
	if len(records) != 0 {
		return Operation{}, ErrUnsettled
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return Operation{}, err
	}
	op := Operation{Token: hex.EncodeToString(random[:]), Owner: o}
	path, err := opPath(op)
	if err != nil {
		return Operation{}, err
	}
	content, err := json.Marshal(Record{Operation: op})
	if err != nil {
		return Operation{}, err
	}
	if err = j.fresh(path, content); err != nil {
		return Operation{}, err
	}
	return op, j.syncDir(operations)
}

func (j *Journal) identify(op Operation, id string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return err
	}
	if err := j.owns(op.Owner); err != nil {
		return err
	}
	path, err := opPath(op)
	if err != nil {
		return err
	}
	record, err := j.readRecord(op.Token)
	if err != nil {
		return err
	}
	if record.Operation != op || record.DelayID != nil || !validDelayID(id) {
		return ErrUnsettled
	}
	record.DelayID = &id
	content, err := json.Marshal(record)
	if err != nil {
		return err
	}
	tmp := path + ".identified"
	if err := j.fresh(tmp, content); err != nil {
		return err
	}
	if err := j.root.Rename(tmp, path); err != nil {
		return err
	}
	return j.syncDir(operations)
}

func (j *Journal) identified(o Owner) ([]Record, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return nil, err
	}
	if err := j.owns(o); err != nil {
		return nil, err
	}
	pairs, err := j.records(o)
	if err != nil {
		return nil, err
	}
	var all []Record
	var promotions []string
	for name, pair := range pairs {
		if pair.base == nil || pair.base.Operation.Owner != o {
			return nil, ErrUnsettled
		}
		if pair.temp == nil && pair.base.DelayID != nil {
			all = append(all, *pair.base)
			continue
		}
		if pair.temp == nil || pair.base.DelayID != nil || pair.temp.Operation != pair.base.Operation || pair.temp.DelayID == nil {
			return nil, ErrUnsettled
		}
		all = append(all, *pair.temp)
		promotions = append(promotions, name)
	}
	slices.Sort(promotions)
	slices.SortFunc(all, func(a, b Record) int { return strings.Compare(a.Operation.Token, b.Operation.Token) })
	for _, name := range promotions {
		file := operations + "/" + name
		tmp, err := j.root.Open(file + ".identified")
		if err != nil {
			return nil, err
		}
		syncErr := errors.Join(tmp.Sync(), tmp.Close())
		if syncErr != nil {
			return nil, syncErr
		}
		if err := j.root.Rename(file+".identified", file); err != nil {
			return nil, err
		}
		if err := j.syncDir(operations); err != nil {
			return nil, err
		}
	}
	return all, nil
}

func (j *Journal) settle(exact Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return err
	}
	if err := j.owns(exact.Operation.Owner); err != nil {
		return err
	}
	path, err := opPath(exact.Operation)
	if err != nil {
		return err
	}
	got, err := j.readRecord(exact.Operation.Token)
	if err != nil {
		return err
	}
	if exact.DelayID == nil || got.DelayID == nil || *exact.DelayID != *got.DelayID || exact.Operation != got.Operation {
		return ErrUnsettled
	}
	if _, err := j.root.Lstat(path + ".identified"); !errors.Is(err, os.ErrNotExist) {
		return ErrUnsettled
	}
	if err := j.root.Remove(path); err != nil {
		return err
	}
	return j.syncDir(operations)
}

func (j *Journal) clearOwned(o Owner) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.check(); err != nil {
		return err
	}
	if err := j.owns(o); err != nil {
		return err
	}
	left, err := j.records(o)
	if err != nil {
		return err
	}
	if len(left) != 0 {
		return fmt.Errorf("%w: operation still pending", ErrUnsettled)
	}
	if _, err := j.readPublication(o); !errors.Is(err, os.ErrNotExist) {
		return ErrUnsettled
	}
	path, _, err := marker(o)
	if err != nil {
		return err
	}
	if err := j.root.Remove(path); err != nil {
		return err
	}
	return j.syncDir(markers)
}
