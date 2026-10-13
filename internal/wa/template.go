package wa

import (
	"math/rand/v2"
	"regexp"
	"strings"
)

// placeholderRe matches {…} without nested braces.
var placeholderRe = regexp.MustCompile(`\{([^{}]*)\}`)

var varNameRe = regexp.MustCompile(`^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?::(.*))?$`)

// RenderTemplate personalises a broadcast message:
//
//   - {nama}          → the recipient's "nama" value (keys are case-insensitive)
//   - {nama:Kak}      → same, falling back to "Kak" when missing or empty
//   - {Halo|Hai|Hei}  → one option picked at random (spintax)
//
// Anything else in braces is left untouched. Unknown variables without a fallback
// render as an empty string, so the recipient never sees a raw "{nama}".
func RenderTemplate(tmpl string, vars map[string]string, rng *rand.Rand) string {
	out := placeholderRe.ReplaceAllStringFunc(tmpl, func(m string) string {
		inner := m[1 : len(m)-1]
		if strings.Contains(inner, "|") {
			opts := strings.Split(inner, "|")
			return opts[rng.IntN(len(opts))]
		}
		sub := varNameRe.FindStringSubmatch(inner)
		if sub == nil {
			return m
		}
		if v := strings.TrimSpace(vars[strings.ToLower(sub[1])]); v != "" {
			return v
		}
		return sub[2]
	})
	return strings.TrimSpace(out)
}
