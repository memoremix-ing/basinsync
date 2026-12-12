package native

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
)

func TestMarginsFeedsEnvelopes(t *testing.T) {
	msg, err := EnvbufEncode(5, 3, []byte{7})
	if err != nil {
		t.Fatal(err)
	}
	feed := append(append([]byte{}, msg...), EnvbufEmptyMargin()...)
	if c, err := EnvbufValidateFeed(feed); err != nil || c != 2 {
		t.Fatal(c, err)
	}
	if l, _ := EnvbufMarginFreeLen(feed); l != uint64(len(msg)) {
		t.Fatal(l)
	}
	last, err := EnvbufParseEndingAt(feed, uint64(len(feed)))
	if err != nil || last.Offset != uint64(len(msg)) || last.Format != 6 || last.MessageLen != 0 {
		t.Fatal(last, err)
	}
	first, _ := EnvbufParseAt(feed, 0)
	if !bytes.Equal(first.Message(feed), []byte{7}) {
		t.Fatal(first)
	}
	if _, err := EnvbufValidateFeed([]byte{1, 2, 3}); err == nil {
		t.Fatal("junk feed accepted")
	}
}

func TestChecksums(t *testing.T) {
	if c := Crc32cAppend(0, []byte("123456789")); c != 0xe3069283 {
		t.Fatalf("%x", c)
	}
	d := Sha384([]byte("abc"))
	if !strings.HasPrefix(hex.EncodeToString(d[:]), "cb00753f45a35e8b") {
		t.Fatal(hex.EncodeToString(d[:]))
	}
}

func TestExtensionsJSON0Keys(t *testing.T) {
	b, err := FlexbuffersEncodeExtension(KindBigInt, "-1")
	if err != nil {
		t.Fatal(err)
	}
	if k, v, err := FlexbuffersDecodeExtension(b); err != nil || k != KindBigInt || v != "-1" {
		t.Fatal(k, v, err)
	}
	if err := FlexbuffersCheckLayout(b); err != nil {
		t.Fatal(err)
	}
	if s, _ := Json0Encode(KindText, []byte("0x")); s != "00x" {
		t.Fatal(s)
	}
	if got := string(Call([]byte(`{"op":"keys.basinCommitMarker","viewpoint":"1"}`))); !strings.HasPrefix(got, `{"ok":"kernelspace/basin/epilogue/`) {
		t.Fatal(got)
	}
}
