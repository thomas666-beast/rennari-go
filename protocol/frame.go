package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"

	"github.com/vmihailenco/msgpack/v5"
)

const (
	DefaultMaxBytes = 64 * 1024
)

var (
	eventRe = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,64}$`)
	nspRe   = regexp.MustCompile(`^/[A-Za-z0-9_.:/-]{0,63}$`)
	idRe    = regexp.MustCompile(`^[0-9]{1,20}$`)
	offRe   = regexp.MustCompile(`^[0-9]+$`)
)

type Frame struct {
	Event     string
	Data      interface{}
	ID        int64
	HasID     bool
	Offset    int64
	HasOffset bool
	Namespace string // empty means "/"
}

func ValidEventName(name string) bool     { return eventRe.MatchString(name) }
func ValidNamespaceName(name string) bool { return nspRe.MatchString(name) }
func ValidID(id int64) bool               { return id >= 0 && idRe.MatchString(strconv.FormatInt(id, 10)) }
func ValidOffset(o int64) bool            { return o >= 0 && offRe.MatchString(strconv.FormatInt(o, 10)) }

type EncodeOptions struct {
	Serializer string
	ID         *int64
	Offset     *int64
	Namespace  string
}

func checkSerializer(s string) (string, error) {
	if s == "" {
		return "msgpack", nil
	}
	if s != "msgpack" && s != "json" {
		return "", fmt.Errorf("unsupported serializer %q", s)
	}
	return s, nil
}

func Encode(event string, payload interface{}, opts EncodeOptions) ([]byte, error) {
	if !ValidEventName(event) {
		return nil, errors.New("encode: invalid event name")
	}
	serializer, err := checkSerializer(opts.Serializer)
	if err != nil {
		return nil, err
	}

	frame := map[string]interface{}{"e": event, "d": payload}

	if opts.ID != nil {
		if !ValidID(*opts.ID) {
			return nil, errors.New("encode: invalid id")
		}
		frame["id"] = *opts.ID
	}
	if opts.Offset != nil {
		if !ValidOffset(*opts.Offset) {
			return nil, errors.New("encode: invalid offset")
		}
		frame["o"] = *opts.Offset
	}
	if opts.Namespace != "" && opts.Namespace != "/" {
		if !ValidNamespaceName(opts.Namespace) {
			return nil, errors.New("encode: invalid namespace")
		}
		frame["n"] = opts.Namespace
	}

	if serializer == "json" {
		return json.Marshal(frame)
	}
	return msgpack.Marshal(frame)
}

type DecodeOptions struct {
	Serializer string
	MaxBytes   int
}

func Decode(bytes []byte, opts DecodeOptions) (*Frame, error) {
	if len(bytes) == 0 {
		return nil, errors.New("decode: empty input")
	}
	serializer, err := checkSerializer(opts.Serializer)
	if err != nil {
		return nil, err
	}
	max := opts.MaxBytes
	if max == 0 {
		max = DefaultMaxBytes
	}
	if len(bytes) > max {
		return nil, errors.New("decode: frame exceeds max_bytes")
	}

	var raw map[string]interface{}
	if serializer == "json" {
		if err := json.Unmarshal(bytes, &raw); err != nil {
			return nil, err
		}
	} else {
		if err := msgpack.Unmarshal(bytes, &raw); err != nil {
			return nil, err
		}
	}
	if raw == nil {
		return nil, errors.New("decode: not a map")
	}

	eRaw, ok := raw["e"]
	if !ok {
		return nil, errors.New("decode: missing e")
	}
	event, ok := eRaw.(string)
	if !ok || !ValidEventName(event) {
		return nil, errors.New("decode: invalid event name")
	}

	dRaw, ok := raw["d"]
	if !ok {
		return nil, errors.New("decode: missing d")
	}

	frame := &Frame{Event: event, Data: dRaw}

	if v, ok := raw["id"]; ok {
		idInt, ok := toInt64(v)
		if !ok || !ValidID(idInt) {
			return nil, errors.New("decode: invalid id")
		}
		frame.ID = idInt
		frame.HasID = true
	}

	if v, ok := raw["o"]; ok {
		offInt, ok := toInt64(v)
		if !ok || !ValidOffset(offInt) {
			return nil, errors.New("decode: invalid offset")
		}
		frame.Offset = offInt
		frame.HasOffset = true
	}

	if v, ok := raw["n"]; ok {
		nspStr, ok := v.(string)
		if !ok || !ValidNamespaceName(nspStr) {
			return nil, errors.New("decode: invalid namespace")
		}
		frame.Namespace = nspStr
	}

	return frame, nil
}

func toInt64(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), true
	case float64:
		if n == float64(int64(n)) {
			return int64(n), true
		}
		return 0, false
	}
	return 0, false
}
