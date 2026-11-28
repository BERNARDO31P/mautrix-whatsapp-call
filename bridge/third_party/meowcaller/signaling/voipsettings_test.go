package signaling

import (
	"os"
	"testing"
)

// TestParseVoipSettings is the KAT for the voip_settings parser, wired to the
// captured sample blob (use_mlow_codec_v1="true", frame_ms="60",
// target_bitrate="24000").
func TestParseVoipSettings(t *testing.T) {
	raw, err := os.ReadFile("testdata/voip_settings_sample.json")
	if err != nil {
		t.Fatal(err)
	}
	vs, err := ParseVoipSettings(raw)
	if err != nil {
		t.Fatalf("ParseVoipSettings: %v", err)
	}
	if !vs.Present || !vs.CodecExplicit {
		t.Errorf("expected present settings with explicit codec selection: %+v", vs)
	}
	if !vs.UseMlowCodecV1 {
		t.Error("UseMlowCodecV1 = false, want true (sample sets it true)")
	}
	if vs.FrameMs != 60 {
		t.Errorf("FrameMs = %d, want 60", vs.FrameMs)
	}
	if vs.TargetBitrate != 24000 {
		t.Errorf("TargetBitrate = %d, want 24000", vs.TargetBitrate)
	}
}

// TestParseVoipSettingsOpus pins the codec lever: use_mlow_codec_v1="false" must
// parse to UseMlowCodecV1=false.
func TestParseVoipSettingsOpus(t *testing.T) {
	vs, err := ParseVoipSettings([]byte(`{"encode":{"use_mlow_codec_v1":"false","frame_ms":"60"}}`))
	if err != nil {
		t.Fatalf("ParseVoipSettings: %v", err)
	}
	if vs.UseMlowCodecV1 || !vs.CodecExplicit || !vs.Present || vs.FrameMs != 60 || vs.TargetBitrate != 0 {
		t.Errorf("unexpected explicit Opus settings: %+v", vs)
	}
}

func TestPartialVoipSettingsPreserveCodec(t *testing.T) {
	vs, err := ParseVoipSettings([]byte(`{"encode":{"frame_ms":"20"}}`))
	if err != nil || vs.CodecExplicit || !vs.Present || !vs.UseMlowCodecV1 || vs.FrameMs != 20 || vs.TargetBitrate != 0 {
		t.Fatalf("partial codec settings: %+v / %v", vs, err)
	}
	vs, err = ParseVoipSettings([]byte(`{"encode":{"use_mlow_codec_v1":"false"}}`))
	if err != nil || !vs.CodecExplicit || !vs.Present || vs.UseMlowCodecV1 || vs.FrameMs != 0 {
		t.Fatalf("explicit codec settings: %+v / %v", vs, err)
	}
	vs, err = ParseVoipSettings([]byte(" \n\t"))
	if err != nil || vs == nil || *vs != (VoipSettings{UseMlowCodecV1: true}) {
		t.Fatalf("empty codec settings: %+v / %v", vs, err)
	}
	vs, err = ParseVoipSettings([]byte(`{"encode":`))
	if err == nil || vs != nil {
		t.Fatalf("malformed codec settings: %+v / %v", vs, err)
	}
}
