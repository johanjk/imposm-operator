package osmmeta

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
)

// AnyTag as a key or value in Scope.Match matches any key or value
// (imposm's __any__).
const AnyTag = "__any__"

// Scope limits the element metadata to the elements a mapping can import
// (elements: mapped): those with a tag its tables match on. It is a
// superset of what imposm imports: filters, relation types and geometry
// checks only take elements out.
type Scope struct {
	// Match per element type ('n', 'w', 'r'): tag key -> accepted values.
	Match map[byte]map[string][]string
}

// Keeps reports whether the scope accepts an element with these tags.
func (s *Scope) Keeps(typ byte, tags map[string]string) bool {
	m := s.Match[typ]
	if len(m) == 0 || len(tags) == 0 {
		return false
	}
	accepts := func(vals []string, v string) bool {
		return slices.Contains(vals, AnyTag) || slices.Contains(vals, v)
	}
	any := m[AnyTag]
	for k, v := range tags {
		if vals, ok := m[k]; ok && accepts(vals, v) {
			return true
		}
		if any != nil && accepts(any, v) {
			return true
		}
	}
	return false
}

// Fingerprint identifies the scope: equal scopes, equal fingerprints.
func (s *Scope) Fingerprint() string {
	canon := map[string]map[string][]string{}
	for typ, m := range s.Match {
		c := map[string][]string{}
		for k, vals := range m {
			v := slices.Clone(vals)
			slices.Sort(v)
			c[k] = slices.Compact(v)
		}
		canon[string(rune(typ))] = c
	}
	b, _ := json.Marshal(canon) // map keys are sorted
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// ErrNoScope: elements: mapped needs the deployed mapping's scope (SetScope)
// before the element metadata is written.
var ErrNoScope = errors.New("osmmeta: elements: mapped needs the deployed mapping's scope")
