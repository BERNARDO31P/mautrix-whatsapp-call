package releasecheck

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

type model struct {
	Services map[string]service `json:"services" yaml:"services"`
}
type service struct {
	Profiles []string          `json:"profiles" yaml:"profiles"`
	ReadOnly bool              `json:"read_only" yaml:"read_only"`
	Depends  map[string]any    `json:"depends_on" yaml:"depends_on"`
	Mounts   []mount           `json:"volumes" yaml:"volumes"`
	CapDrop  []string          `json:"cap_drop" yaml:"cap_drop"`
	Ports    []any             `json:"ports" yaml:"ports"`
	Entry    any               `json:"entrypoint" yaml:"entrypoint"`
	Env      map[string]string `json:"environment" yaml:"environment"`
}
type mount struct {
	Source   string `json:"source" yaml:"source"`
	Target   string `json:"target" yaml:"target"`
	ReadOnly bool   `json:"read_only" yaml:"read_only"`
	Bind     struct {
		CreateHostPath bool `json:"create_host_path" yaml:"create_host_path"`
	} `json:"bind" yaml:"bind"`
}

func compose(t *testing.T, name string, render bool) model {
	t.Helper()
	file := filepath.Join("..", "..", "..", "build", "go", "go-runtime", name)
	var m model
	if bin := os.Getenv("MATRIXRTC_TEST_COMPOSE"); render && bin != "" {
		cmd := exec.Command(bin, "-f", file, "--profile", "matrixrtc-go-preparation", "config", "--format", "json")
		cmd.Env = append(os.Environ(), "COMPOSE_PROFILES=", "COMPOSE_ENV_FILES=",
			"MATRIXRTC_GO_WORKER_UID=2000", "MATRIXRTC_GO_SOCKET_GID=29319", "MATRIXRTC_GO_CONNECTOR_UID=1337",
			"MATRIXRTC_GO_RUNTIME_DIR=/srv/test/socket", "MATRIXRTC_GO_STATE_DIR=/srv/test/state", "MATRIXRTC_GO_CONFIG_DIR=/srv/test/config",
			"MATRIXRTC_GO_BRIDGE_ARTIFACT_DIR=/srv/release/bridge", "MATRIXRTC_GO_IMAGE_CONTEXT=/srv/release/worker",
			"MATRIXRTC_GO_REGISTRATION=/srv/test/private/registration.yaml")
		data, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &m); err != nil {
			t.Fatal(err)
		}
	} else {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if err := yaml.Unmarshal(data, &m); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range m.Services {
		for _, v := range s.Mounts {
			if v.Bind.CreateHostPath {
				t.Fatalf("Compose may create bind source for %s", v.Target)
			}
		}
	}
	return m
}

func mounts(s service) map[string]mount {
	m := map[string]mount{}
	for _, v := range s.Mounts {
		m[v.Target] = v
	}
	return m
}

func TestFreshComposeSeparatesRegistrationAndUsesExactSharedSocket(t *testing.T) {
	m := compose(t, "compose.initial-go.yml", true)
	worker, wok := m.Services["mautrix-whatsapp-call-go-worker"]
	prep, pok := m.Services["mautrix-whatsapp-call-go-prepare"]
	connector, cok := m.Services["mautrix-whatsapp"]
	if len(m.Services) != 3 || !wok || !pok || !cok || !slices.Equal(prep.Profiles, []string{"matrixrtc-go-preparation"}) ||
		!worker.ReadOnly || !prep.ReadOnly || connector.Depends != nil {
		t.Fatal("unexpected fresh Compose service scope")
	}
	w, p, c := mounts(worker), mounts(prep), mounts(connector)
	const registration = "/run/secrets/mautrix-whatsapp-registration.yaml"
	if _, ok := w[registration]; ok {
		t.Fatal("worker can read registration")
	}
	if _, ok := c[registration]; ok {
		t.Fatal("connector gained preparation registration mount")
	}
	ws, ok := w["/run/mautrix-whatsapp-call-go"]
	cs, cok := c["/run/mautrix-whatsapp-call"]
	if !p[registration].ReadOnly || !w["/run/matrixrtc-go/config"].ReadOnly || !ok || !cok || ws.Source == "" || ws.Source != cs.Source {
		t.Fatal("credential binding or shared socket changed")
	}
}

func TestShadowComposeDoesNotExposePortsOrAddAnEntryPoint(t *testing.T) {
	m := compose(t, "compose.go-worker.yml", false)
	s, ok := m.Services["mautrix-whatsapp-call-go-worker"]
	_, hasConfig := s.Env["RTC_GO_WORKER_CONFIG"]
	if !ok || len(m.Services) != 1 || !reflect.DeepEqual(s.Profiles, []string{"matrixrtc-go"}) ||
		!s.ReadOnly || !slices.Equal(s.CapDrop, []string{"ALL"}) || s.Ports != nil || s.Entry != nil ||
		len(s.Mounts) != 4 || !hasConfig {
		t.Fatal("unexpected shadow Compose service scope")
	}
}
