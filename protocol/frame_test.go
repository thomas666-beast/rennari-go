package protocol

import (
	"encoding/hex"
	"reflect"
	"testing"
)

func fromHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad hex: %v", err)
	}
	return b
}

func TestDecodePerlFixtures(t *testing.T) {
	cases := []struct {
		name    string
		hex     string
		event   string
		hasID   bool
		id      int64
		hasOff  bool
		off     int64
		payload map[string]interface{}
	}{
		{"smile", "82a165a5736d696c65a16481a16e01", "smile", false, 0, false, 0, map[string]interface{}{"n": int8(1)}},
		{"smile id", "83a16481a16e01a269642aa165a5736d696c65", "smile", true, 42, false, 0, map[string]interface{}{"n": int8(1)}},
		{"smile offset", "83a165a5736d696c65a16f07a16481a16e01", "smile", false, 0, true, 7, map[string]interface{}{"n": int8(1)}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			frame, err := Decode(fromHex(t, c.hex), DecodeOptions{})
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if frame.Event != c.event {
				t.Errorf("event = %q", frame.Event)
			}
			if frame.HasID != c.hasID || (c.hasID && frame.ID != c.id) {
				t.Errorf("id mismatch")
			}
			if frame.HasOffset != c.hasOff || (c.hasOff && frame.Offset != c.off) {
				t.Errorf("offset mismatch")
			}
			if !reflect.DeepEqual(frame.Data, c.payload) {
				t.Errorf("payload = %#v, want %#v", frame.Data, c.payload)
			}
		})
	}
}

func TestRoundTrip(t *testing.T) {
	for _, serializer := range []string{"msgpack", "json"} {
		id := int64(42)
		off := int64(7)
		bytes, err := Encode("chat", map[string]interface{}{"text": "hi"}, EncodeOptions{Serializer: serializer, ID: &id, Offset: &off, Namespace: "/chat"})
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		frame, err := Decode(bytes, DecodeOptions{Serializer: serializer})
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if !frame.HasID || frame.ID != 42 || !frame.HasOffset || frame.Offset != 7 || frame.Namespace != "/chat" {
			t.Errorf("%s round-trip mismatch: %+v", serializer, frame)
		}
	}
}

func TestDecodeRejects(t *testing.T) {
	cases := []struct {
		name   string
		bytes  []byte
		serial string
	}{
		{"empty", []byte{}, ""},
		{"garbage", []byte{0xff, 0xff, 0xff}, ""},
		{"json not map", []byte(`[1,2,3]`), "json"},
		{"missing data", []byte(`{"e":"ping"}`), "json"},
		{"bad id", []byte(`{"e":"ping","d":null,"id":"x"}`), "json"},
		{"negative offset", []byte(`{"e":"ping","d":null,"o":-1}`), "json"},
		{"bad namespace", []byte(`{"e":"ping","d":null,"n":"chat"}`), "json"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Decode(c.bytes, DecodeOptions{Serializer: c.serial})
			if err == nil {
				t.Errorf("expected error")
			}
		})
	}
}

func TestDecimalStrings(t *testing.T) {
	frame, err := Decode([]byte(`{"e":"ping","d":{},"id":"0007","o":"3"}`), DecodeOptions{Serializer: "json"})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !frame.HasID || frame.ID != 7 || !frame.HasOffset || frame.Offset != 3 {
		t.Errorf("got %+v", frame)
	}
}

func TestToInt64(t *testing.T) {
	good := []interface{}{int8(7), uint8(7), int64(7), float64(7), "7", "0007"}
	for _, v := range good {
		if n, ok := ToInt64(v); !ok || n != 7 {
			t.Errorf("ToInt64(%#v) = %d, %v", v, n, ok)
		}
	}
	bad := []interface{}{nil, "", "abc", "-1", 1.5, float64(-1), uint64(1 << 63), true}
	for _, v := range bad {
		if _, ok := ToInt64(v); ok {
			t.Errorf("ToInt64(%#v) should fail", v)
		}
	}
}

func TestValidEventName(t *testing.T) {
	for _, s := range []string{"smile", "chat.message", "ns:evt", "a-b_c.1:2"} {
		if !ValidEventName(s) {
			t.Errorf("%q should be valid", s)
		}
	}
	for _, s := range []string{"", "bad\n", "with space", "ünïcode"} {
		if ValidEventName(s) {
			t.Errorf("%q should be invalid", s)
		}
	}
}
