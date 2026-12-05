package normalize

import (
	"errors"
	"testing"
)

func TestUsernameSameKey(t *testing.T) {
	groups := [][]string{
		{"alice", "Alice", "ALICE", " alice ", "ａｌｉｃｅ"}, // case, spaces, fullwidth (NFKC)
		{"alice.dev", "Alice.Dev", "ALICE.DEV"},
		{"bob_42", "Bob_42", "ＢＯＢ＿４２"},
	}
	for _, g := range groups {
		_, want, err := Username(g[0])
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range g[1:] {
			_, got, err := Username(in)
			if err != nil || got != want {
				t.Errorf("Username(%q) = %q, %v; want %q", in, got, err, want)
			}
		}
	}
	if d, k, _ := Username("Alice.Dev"); d != "Alice.Dev" || k != "U#alice.dev" {
		t.Errorf("display/key = %q/%q", d, k)
	}
}

func TestUsernameRejects(t *testing.T) {
	cases := map[string]error{
		"ab":                              ErrLength,
		"a234567890123456789012345678901": ErrLength,
		"hello world":                     ErrBadChar,
		"bob!":                            ErrBadChar,
		"pаypal":                          ErrBadChar, // Cyrillic а: the ASCII-only rule blocks lookalikes
		".alice":                          ErrBadDots,
		"alice.":                          ErrBadDots,
		"al..ice":                         ErrBadDots,
		"Admin":                           ErrReserved,
		"SUPPORT":                         ErrReserved,
		"admin2":                          nil,
	}
	for in, want := range cases {
		_, _, err := Username(in)
		if !errors.Is(err, want) {
			t.Errorf("Username(%q) error = %v, want %v", in, err, want)
		}
	}
}

// norm(norm(x)) == norm(x)
func TestIdempotent(t *testing.T) {
	for _, in := range []string{"Alice.Dev", "ｂｏｂ_42", "x_y.z"} {
		_, k1, err := Username(in)
		if err != nil {
			t.Fatal(in, err)
		}
		_, k2, err := Username(k1[2:])
		if err != nil || k1 != k2 {
			t.Errorf("norm(norm(%q)): %q then %q (%v)", in, k1, k2, err)
		}
	}
	for _, in := range []string{"A.B+c@Gmail.com", "x@Bücher.de", "Me@Example.COM"} {
		k1, err := Email(in)
		if err != nil {
			t.Fatal(in, err)
		}
		k2, err := Email(k1[2:])
		if err != nil || k1 != k2 {
			t.Errorf("norm(norm(%q)): %q then %q (%v)", in, k1, k2, err)
		}
	}
}

func TestEmail(t *testing.T) {
	same := [][]string{
		{"alice@gmail.com", "Alice@Gmail.com", "a.l.i.c.e@gmail.com", "alice+shopping@gmail.com",
			"alice@googlemail.com", " ALICE@GMAIL.COM. ", "ａｌｉｃｅ＠ｇｍａｉｌ．ｃｏｍ"},
		{"bob@example.com", "BOB@Example.com"},
	}
	for _, g := range same {
		want, err := Email(g[0])
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range g[1:] {
			got, err := Email(in)
			if err != nil || got != want {
				t.Errorf("Email(%q) = %q, %v; want %q", in, got, err, want)
			}
		}
	}
	exact := map[string]string{
		"carol+x@example.com": "E#carol+x@example.com", // +tag kept outside gmail
		"a.b@example.com":     "E#a.b@example.com",     // dots kept outside gmail
		"x@Bücher.de":         "E#x@xn--bcher-kva.de",  // punycode
		"y@münchen.de":        "E#y@xn--mnchen-3ya.de",
	}
	for in, want := range exact {
		if got, err := Email(in); err != nil || got != want {
			t.Errorf("Email(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "alice", "@gmail.com", "alice@", "alice@localhost",
		"a b@x.com", "a@b@c.com", "+tag@gmail.com", "x@a..com"} {
		if _, err := Email(bad); err == nil {
			t.Errorf("Email(%q) should fail", bad)
		}
	}
}

// Sample strings from RFC 3492.
func TestPunycode(t *testing.T) {
	cases := map[string]string{
		"bücher":    "bcher-kva",
		"münchen":   "mnchen-3ya",
		"他们为什么不说中文": "ihqwcrb4cv8a8dqg056pqjye",
		"ü":         "tda",
	}
	for in, want := range cases {
		if got := punycode([]rune(in)); got != want {
			t.Errorf("punycode(%q) = %q, want %q", in, got, want)
		}
	}
}
