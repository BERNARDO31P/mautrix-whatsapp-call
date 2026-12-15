// Buildtool is a standard-library-only release packager for the Go bridge.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
)

func sortedKeys[V any](m map[string]V) []string { return slices.Sorted(maps.Keys(m)) }

func decodeObject(source io.Reader, max int64) (map[string]json.RawMessage, error) {
	data, err := io.ReadAll(io.LimitReader(source, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > max {
		return nil, errors.New("JSON exceeds its size limit")
	}
	r := json.NewDecoder(bytes.NewReader(data))
	if start, err := r.Token(); err != nil || start != json.Delim('{') {
		return nil, errors.New("expected JSON object")
	}
	m := map[string]json.RawMessage{}
	for r.More() {
		k, err := r.Token()
		if err != nil {
			return nil, err
		}
		key, ok := k.(string)
		if !ok || m[key] != nil {
			return nil, errors.New("unexpected or duplicate JSON field")
		}
		var raw json.RawMessage
		if err := r.Decode(&raw); err != nil {
			return nil, err
		}
		m[key] = raw
	}
	if end, err := r.Token(); err != nil || end != json.Delim('}') {
		return nil, errors.New("invalid JSON object")
	}
	if _, err := r.Token(); err != io.EOF {
		return nil, errors.New("trailing JSON data")
	}
	return m, nil
}

func run(args []string) error {
	if len(args) < 1 {
		return errors.New("missing buildtool command")
	}
	exact := func(n int) error {
		if len(args) != n+1 {
			return fmt.Errorf("invalid arguments for %s", args[0])
		}
		return nil
	}
	switch args[0] {
	case "source-digest":
		if err := exact(2); err != nil {
			return err
		}
		s, err := sourceDigest(args[1], args[2])
		if err == nil {
			fmt.Println(s)
		}
		return err
	case "livekit-zip":
		if err := exact(0); err != nil {
			return err
		}
		s, err := livekitMetadata(os.Stdin, "")
		if err == nil {
			fmt.Println(s)
		}
		return err
	case "verify-livekit-replace":
		if err := exact(1); err != nil {
			return err
		}
		_, err := livekitMetadata(os.Stdin, args[1])
		return err
	case "materialize-livekit":
		if err := exact(2); err != nil {
			return err
		}
		return materializeLivekit(args[1], args[2])
	case "verify-parity-tests":
		if err := exact(1); err != nil {
			return err
		}
		if err := verifyTests(args[1], parityChecks); err != nil {
			return err
		}
		fmt.Println("Go call parity regressions: PASS")
		return nil
	case "verify":
		if err := exact(1); err != nil {
			return err
		}
		if err := verifyArchive(args[1]); err != nil {
			return err
		}
	case "package":
		flags := flag.NewFlagSet("package", flag.ContinueOnError)
		archive := flags.String("archive", "", "output archive")
		runtime := flags.String("runtime", "", "runtime scripts directory")
		licenses := flags.String("license-root", "", "repository root")
		sdk := flags.String("sdk-license", "", "LiveKit license")
		bridge := flags.String("bridge", "", "bridge executable")
		worker := flags.String("worker", "", "worker executable")
		tests := flags.String("tests", "", "Go test evidence")
		workerProof := flags.String("worker-proof", "", "worker build proof")
		bridgeProof := flags.String("bridge-proof", "", "connector build proof")
		digest := flags.String("source-digest", "", "source SHA-256")
		revision := flags.String("source-revision", "", "committed source revision")
		bridgeBase := flags.String("bridge-base-revision", "", "reviewed original connector base revision")
		launcher := flags.String("bridge-stock-launcher-sha256", "", "reviewed stock connector launcher SHA-256")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		var missing bool
		flags.VisitAll(func(f *flag.Flag) {
			if f.Name != "source-revision" && f.Name != "bridge-base-revision" && f.Name != "bridge-stock-launcher-sha256" && f.Value.String() == "" {
				missing = true
			}
		})
		if missing || flags.NArg() != 0 {
			return errors.New("incomplete package inputs")
		}
		files := packagePaths(*runtime, *licenses, *sdk, *bridge, *worker)
		record, err := buildRecord(files, *digest, *tests, *workerProof, *bridgeProof, *revision)
		if err != nil {
			return err
		}
		if *bridgeBase != "" {
			if !bridgeBasePattern.MatchString(*bridgeBase) || *revision == "" {
				return errors.New("invalid reviewed connector base revision")
			}
			record["bridge_base_revision"] = *bridgeBase
		}
		if *launcher != "" {
			if *bridgeBase == "" || !hashPattern.MatchString(*launcher) {
				return errors.New("invalid stock connector launcher hash")
			}
			record["bridge_stock_launcher_sha256"] = *launcher
		}
		if err := createArchive(*archive, files, record); err != nil {
			return err
		}
	case "extract-record":
		if err := exact(2); err != nil {
			return err
		}
		return extractRecord(args[1], args[2])
	default:
		return fmt.Errorf("unknown buildtool command %q", args[0])
	}
	fmt.Println("Go runtime package verification: PASS")
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "buildtool:", err)
		os.Exit(1)
	}
}
