// Command basinsync-oracle answers ORACLE-INTERFACE.md requests through the
// typed Go API, so the vectors oracle checks the binding, not just bsn_call.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"

	native "basinsync/native"
)

// The oracle refuses to materialize larger envelopes.
const maxEnvelope = 1 << 24

type request map[string]json.RawMessage

func (r request) has(name string) bool { _, ok := r[name]; return ok }

func (r request) str(name string) (string, error) {
	raw, ok := r[name]
	if !ok {
		return "", fmt.Errorf("missing field `%s`", name)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", fmt.Errorf("`%s` must be a string", name)
	}
	return s, nil
}

// integer accepts decimal strings and integral JSON numbers.
func (r request) integer(name string) (string, error) {
	raw, ok := r[name]
	if !ok {
		return "", fmt.Errorf("missing field `%s`", name)
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, nil
	}
	var n json.Number
	if json.Unmarshal(raw, &n) == nil {
		if _, ok := new(big.Int).SetString(n.String(), 10); ok {
			return n.String(), nil
		}
	}
	return "", fmt.Errorf("`%s` must be a decimal string", name)
}

func (r request) small(name string) (uint64, error) {
	d, err := r.integer(name)
	if err != nil {
		return 0, err
	}
	v, ok := new(big.Int).SetString(d, 10)
	if !ok || v.Sign() < 0 || !v.IsUint64() {
		return 0, fmt.Errorf("`%s` out of range", name)
	}
	return v.Uint64(), nil
}

func (r request) bytes(name string) ([]byte, error) {
	raw, ok := r[name]
	if !ok {
		return nil, fmt.Errorf("missing field `%s`", name)
	}
	var xs []json.Number
	if err := json.Unmarshal(raw, &xs); err != nil {
		return nil, fmt.Errorf("`%s` must be a byte array", name)
	}
	out := make([]byte, len(xs))
	for i, x := range xs {
		var v uint8
		if _, err := fmt.Sscan(x.String(), &v); err != nil || x.String() != fmt.Sprint(v) {
			return nil, fmt.Errorf("`%s` must contain integers 0-255", name)
		}
		out[i] = v
	}
	return out, nil
}

func (r request) exactlyOne(names ...string) (string, error) {
	found := ""
	for _, n := range names {
		if r.has(n) {
			if found != "" {
				return "", errors.New("exactly one of " + strings.Join(names, ", ") + " is required")
			}
			found = n
		}
	}
	if found == "" {
		return "", errors.New("exactly one of " + strings.Join(names, ", ") + " is required")
	}
	return found, nil
}

func byteArray(b []byte) []int {
	out := make([]int, len(b))
	for i, x := range b {
		out[i] = int(x)
	}
	return out
}

var kinds = map[string]uint8{
	"text": native.KindText, "bigint": native.KindBigInt, "bytes": native.KindBytes,
	"wellKnownSymbol": native.KindWellKnownSymbol, "globalSymbol": native.KindGlobalSymbol,
}

func kindName(k uint8) string {
	for n, v := range kinds {
		if v == k {
			return n
		}
	}
	return "?"
}

// handle returns the ok value, or nil and an error; unsupported is signalled
// by delegating to native.Call.
func handle(line []byte, r request) (any, error, bool) {
	op, err := r.str("op")
	if err != nil {
		return nil, err, false
	}
	switch op {
	case "lexidecimal.encode", "diffuse16.encode", "timeline.key":
		field := map[string]string{"timeline.key": "milestone"}[op]
		if field == "" {
			field = "value"
		}
		v, err := r.integer(field)
		if err != nil {
			return nil, err, false
		}
		f := map[string]func(string) (string, error){
			"lexidecimal.encode": native.LexidecimalEncode, "diffuse16.encode": native.Diffuse16Encode, "timeline.key": native.TimelineKey,
		}[op]
		s, err := f(v)
		return s, err, false
	case "lexidecimal.decode", "diffuse16.decode", "timeline.milestone", "flow.normalize":
		field := map[string]string{"timeline.milestone": "key", "flow.normalize": "id"}[op]
		if field == "" {
			field = "text"
		}
		t, err := r.str(field)
		if err != nil {
			return nil, err, false
		}
		f := map[string]func(string) (string, error){
			"lexidecimal.decode": native.LexidecimalDecode, "diffuse16.decode": native.Diffuse16Decode,
			"timeline.milestone": native.TimelineMilestone, "flow.normalize": native.FlowNormalize,
		}[op]
		s, err := f(t)
		return s, err, false
	case "lexidecimal.sizePrefix":
		size, err := r.small("size")
		if err != nil {
			return nil, err, false
		}
		var neg bool
		if raw, ok := r["negative"]; !ok || json.Unmarshal(raw, &neg) != nil {
			return nil, errors.New("`negative` must be a boolean"), false
		}
		s, err := native.LexidecimalSizePrefix(size, neg)
		return s, err, false
	case "envbuf.encode":
		format, err := r.small("format")
		if err != nil {
			return nil, err, false
		}
		power, err := r.small("alignmentPower")
		if err != nil {
			return nil, err, false
		}
		if format > 7 || power > 31 {
			return nil, errors.New("format or alignmentPower out of range"), false
		}
		content, err := r.bytes("content")
		if err != nil {
			return nil, err, false
		}
		total, err := native.EnvbufEnvelopeLen(uint64(len(content)), uint8(power))
		if err != nil {
			return nil, err, false
		}
		if total > maxEnvelope {
			return nil, errors.New("envelope too large for the oracle"), false
		}
		b, err := native.EnvbufEncode(uint8(format), uint8(power), content)
		return byteArray(b), err, false
	case "envbuf.decode":
		wire, err := r.bytes("wire")
		if err != nil {
			return nil, err, false
		}
		env, err := native.EnvbufDecodeOne(wire)
		if err != nil {
			return nil, err, false
		}
		return map[string]any{"format": env.Format, "content": byteArray(env.Message(wire))}, nil, false
	case "flexbuffers.encodeExtension":
		name, err := r.exactlyOne("bigint", "wellKnownSymbol", "globalSymbol")
		if err != nil {
			return nil, err, false
		}
		var v string
		if name == "bigint" {
			v, err = r.integer(name)
		} else {
			v, err = r.str(name)
		}
		if err != nil {
			return nil, err, false
		}
		b, err := native.FlexbuffersEncodeExtension(kinds[name], v)
		return byteArray(b), err, false
	case "flexbuffers.decodeExtension":
		wire, err := r.bytes("wire")
		if err != nil {
			return nil, err, false
		}
		k, v, err := native.FlexbuffersDecodeExtension(wire)
		return map[string]string{kindName(k): v}, err, false
	case "json0.encode":
		name, err := r.exactlyOne("text", "bigint", "bytes", "wellKnownSymbol", "globalSymbol")
		if err != nil {
			return nil, err, false
		}
		var v []byte
		switch name {
		case "bytes":
			v, err = r.bytes(name)
		case "bigint":
			var s string
			s, err = r.integer(name)
			v = []byte(s)
		default:
			var s string
			s, err = r.str(name)
			v = []byte(s)
		}
		if err != nil {
			return nil, err, false
		}
		s, err := native.Json0Encode(kinds[name], v)
		return s, err, false
	case "json0.decode":
		wire, err := r.str("wire")
		if err != nil {
			return nil, err, false
		}
		k, v, err := native.Json0Decode(wire)
		if err != nil {
			return nil, err, false
		}
		if k == native.KindBytes {
			return map[string]any{"bytes": byteArray(v)}, nil, false
		}
		return map[string]string{kindName(k): string(v)}, nil, false
	}
	return nil, nil, true
}

func respond(line []byte) []byte {
	var r request
	if err := json.Unmarshal(line, &r); err != nil || r == nil {
		return native.Call(line)
	}
	v, err, delegate := handle(line, r)
	switch {
	case delegate:
		return native.Call(line)
	case err != nil:
		b, _ := json.Marshal(map[string]string{"error": err.Error()})
		return b
	default:
		b, _ := json.Marshal(map[string]any{"ok": v})
		return b
	}
}

func main() {
	in := bufio.NewReader(os.Stdin)
	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	for {
		line, err := in.ReadBytes('\n')
		if len(line) == 0 && err != nil {
			return
		}
		line = []byte(strings.TrimRight(string(line), "\r\n"))
		out.Write(respond(line))
		out.WriteByte('\n')
		out.Flush()
		if err != nil {
			return
		}
	}
}
