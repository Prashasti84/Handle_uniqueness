// Package normalize turns user input into canonical uniqueness keys
// (design doc §4).
//
// Two strings that a human would read as the same name must produce the same
// key. Everything downstream (Bloom filter, caches, database) only ever sees
// keys produced here.
package normalize

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Version is stored on every item so rule changes can be detected and backfilled.
const Version = 1

var (
	ErrLength   = errors.New("must be 3 to 30 characters")
	ErrBadChar  = errors.New("only letters a-z, digits, '.' and '_' are allowed")
	ErrBadDots  = errors.New("cannot start or end with '.' or contain '..'")
	ErrReserved = errors.New("this name is reserved")
	ErrBadEmail = errors.New("invalid email address")
)

var reserved = map[string]bool{}

func init() {
	for _, w := range []string{
		"admin", "administrator", "root", "support", "help", "api", "www",
		"mail", "security", "system", "staff", "official", "moderator",
		"null", "undefined", "login", "signup", "settings", "about",
	} {
		reserved[w] = true
	}
}

// Username returns the display form (as typed, trimmed) and the uniqueness key:
//
//	n   = casefold(NFKC(trim(input)))     "Alice.Dev" -> "alice.dev"
//	validate  ^[a-z0-9._]{3,30}$
//	reject    reserved words
//	key = "U#" + n
func Username(raw string) (display, key string, err error) {
	display = strings.TrimSpace(foldWidth(raw))
	n := strings.ToLower(display)
	if c := utf8.RuneCountInString(n); c < 3 || c > 30 {
		return "", "", ErrLength
	}
	for _, r := range n {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '.' || r == '_') {
			return "", "", ErrBadChar
		}
	}
	if strings.HasPrefix(n, ".") || strings.HasSuffix(n, ".") || strings.Contains(n, "..") {
		return "", "", ErrBadDots
	}
	if reserved[n] {
		return "", "", ErrReserved
	}
	return display, "U#" + n, nil
}

// Email returns the uniqueness key:
//
//	domain = lowercase(punycode(domain))
//	local  = lowercase(local)
//	gmail.com / googlemail.com: remove ".", strip "+tag", domain = gmail.com
//	key = "E#" + local + "@" + domain
func Email(raw string) (key string, err error) {
	s := strings.TrimSpace(foldWidth(raw))
	at := strings.LastIndexByte(s, '@')
	if at <= 0 || at == len(s)-1 || len(s) > 254 || strings.ContainsAny(s, " \t\r\n,;<>()[]\\\"") {
		return "", ErrBadEmail
	}
	local := strings.ToLower(s[:at])
	if strings.Contains(local, "@") {
		return "", ErrBadEmail
	}
	domain, err := asciiDomain(strings.TrimSuffix(s[at+1:], "."))
	if err != nil {
		return "", err
	}
	if domain == "gmail.com" || domain == "googlemail.com" {
		if i := strings.IndexByte(local, '+'); i >= 0 {
			local = local[:i]
		}
		local = strings.ReplaceAll(local, ".", "")
		domain = "gmail.com"
	}
	if local == "" {
		return "", ErrBadEmail
	}
	return "E#" + local + "@" + domain, nil
}

// asciiDomain lowercases a domain and converts internationalized labels to
// punycode ("bücher.de" -> "xn--bcher-kva.de").
func asciiDomain(d string) (string, error) {
	d = strings.ToLower(d)
	labels := strings.Split(d, ".")
	if len(labels) < 2 {
		return "", ErrBadEmail
	}
	for i, l := range labels {
		if l == "" || len(l) > 63 {
			return "", ErrBadEmail
		}
		ascii := true
		for _, r := range l {
			if r >= utf8.RuneSelf {
				ascii = false
				if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
					return "", ErrBadEmail
				}
			}
		}
		if !ascii {
			labels[i] = "xn--" + punycode([]rune(l))
		}
	}
	return strings.Join(labels, "."), nil
}

// foldWidth maps fullwidth ASCII (U+FF01..U+FF5E) to normal ASCII. This is the
// part of Unicode NFKC that matters for ASCII-only handles; production can run
// full NFKC (golang.org/x/text/unicode/norm) instead.
func foldWidth(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 0xFF01 && r <= 0xFF5E:
			return r - 0xFF01 + '!'
		case r == 0x3000: // ideographic space
			return ' '
		}
		return r
	}, s)
}

// punycode encodes one domain label (RFC 3492).
func punycode(input []rune) string {
	const (
		base, tmin, tmax, skew, damp = 36, 1, 26, 38, 700
	)
	adapt := func(delta, numPoints int, first bool) int {
		if first {
			delta /= damp
		} else {
			delta /= 2
		}
		delta += delta / numPoints
		k := 0
		for delta > ((base-tmin)*tmax)/2 {
			delta /= base - tmin
			k += base
		}
		return k + (base-tmin+1)*delta/(delta+skew)
	}
	digit := func(d int) byte {
		if d < 26 {
			return byte('a' + d)
		}
		return byte('0' + d - 26)
	}

	var out []byte
	for _, r := range input {
		if r < 0x80 {
			out = append(out, byte(r))
		}
	}
	b := len(out)
	h := b
	if b > 0 {
		out = append(out, '-')
	}
	n, delta, bias := 128, 0, 72
	for h < len(input) {
		m := int(unicode.MaxRune) + 1
		for _, r := range input {
			if int(r) >= n && int(r) < m {
				m = int(r)
			}
		}
		delta += (m - n) * (h + 1)
		n = m
		for _, r := range input {
			if int(r) < n {
				delta++
			}
			if int(r) == n {
				q := delta
				for k := base; ; k += base {
					t := k - bias
					if t < tmin {
						t = tmin
					} else if t > tmax {
						t = tmax
					}
					if q < t {
						break
					}
					out = append(out, digit(t+(q-t)%(base-t)))
					q = (q - t) / (base - t)
				}
				out = append(out, digit(q))
				bias = adapt(delta, h+1, h == b)
				delta = 0
				h++
			}
		}
		delta++
		n++
	}
	return string(out)
}
