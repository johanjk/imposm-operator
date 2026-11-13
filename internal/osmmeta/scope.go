package osmmeta

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"sync"
)

// AnyTag as a key or value in Rule.Match, or as a value in a filter,
// matches any key or value (imposm's __any__).
const AnyTag = "__any__"

// Scope limits the element metadata to the elements a mapping can import
// (elements: mapped): those one of its tables matches and whose filters
// they pass. It is a superset of what imposm imports: imposm also drops
// elements by their geometry (closed ways and area tags, invalid
// polygons), which a tag rule cannot tell.
type Scope struct {
	// Rules per element type ('n', 'w', 'r'); one accepting an element is
	// enough.
	Rules map[byte][]Rule

	once sync.Once
	res  map[string]*regexp.Regexp
	bad  error
}

// Rule is one table's mapping for one element type, with its filters, as
// imposm applies them (mapping/filter.go, mapping.go addFilters).
type Rule struct {
	// Match: tag key -> values; the element needs one (AnyTag: any key or
	// value).
	Match map[string][]string `json:"match"`
	// Require: every key present with one of its values (AnyTag: any).
	Require map[string][]string `json:"require,omitempty"`
	// Reject: no key present with one of its values (AnyTag: any).
	Reject map[string][]string `json:"reject,omitempty"`
	// RequireRegexp, RejectRegexp: the same, values matched by a regexp.
	RequireRegexp map[string]string `json:"require_regexp,omitempty"`
	RejectRegexp  map[string]string `json:"reject_regexp,omitempty"`
	// RelationTypes: relations only; the type tag must be one (nil: any).
	RelationTypes []string `json:"relation_types,omitempty"`
}

// compile builds the rules' regexps once (Keeps runs on several
// goroutines).
func (s *Scope) compile() error {
	s.once.Do(func() {
		s.res = map[string]*regexp.Regexp{}
		for _, rules := range s.Rules {
			for _, r := range rules {
				for _, m := range []map[string]string{r.RequireRegexp, r.RejectRegexp} {
					for _, re := range m {
						if _, ok := s.res[re]; ok {
							continue
						}
						c, err := regexp.Compile(re)
						if err != nil && s.bad == nil {
							s.bad = err
						}
						s.res[re] = c
					}
				}
			}
		}
	})
	return s.bad
}

// Err reports an invalid regexp in the rules (imposm refuses such a
// mapping too).
func (s *Scope) Err() error { return s.compile() }

// Keeps reports whether the scope accepts an element with these tags.
func (s *Scope) Keeps(typ byte, tags map[string]string) bool {
	if len(tags) == 0 || s.compile() != nil {
		return false
	}
	for i := range s.Rules[typ] {
		if s.keeps(&s.Rules[typ][i], tags) {
			return true
		}
	}
	return false
}

func has(vals []string, v string) bool {
	return slices.Contains(vals, AnyTag) || slices.Contains(vals, v)
}

func (s *Scope) keeps(r *Rule, tags map[string]string) bool {
	matched := false
	for k, v := range tags {
		if vals, ok := r.Match[k]; ok && has(vals, v) {
			matched = true
			break
		}
		if vals, ok := r.Match[AnyTag]; ok && has(vals, v) {
			matched = true
			break
		}
	}
	if !matched {
		return false
	}
	if r.RelationTypes != nil && !slices.Contains(r.RelationTypes, tags["type"]) {
		return false
	}
	for k, vals := range r.Require {
		if v, ok := tags[k]; !ok || !has(vals, v) {
			return false
		}
	}
	for k, vals := range r.Reject {
		if v, ok := tags[k]; ok && has(vals, v) {
			return false
		}
	}
	for k, re := range r.RequireRegexp {
		if v, ok := tags[k]; !ok || !s.res[re].MatchString(v) {
			return false
		}
	}
	for k, re := range r.RejectRegexp {
		if v, ok := tags[k]; ok && s.res[re].MatchString(v) {
			return false
		}
	}
	return true
}

// Fingerprint identifies the scope: equal scopes, equal fingerprints
// (whatever the order of rules and values).
func (s *Scope) Fingerprint() string {
	canon := map[string][]string{}
	sorted := func(v []string) []string {
		v = slices.Clone(v)
		slices.Sort(v)
		return slices.Compact(v)
	}
	for typ, rules := range s.Rules {
		var rs []string
		for _, r := range rules {
			c := r
			c.Match, c.Require, c.Reject = map[string][]string{}, nil, nil
			for k, v := range r.Match {
				c.Match[k] = sorted(v)
			}
			if len(r.Require) > 0 {
				c.Require = map[string][]string{}
				for k, v := range r.Require {
					c.Require[k] = sorted(v)
				}
			}
			if len(r.Reject) > 0 {
				c.Reject = map[string][]string{}
				for k, v := range r.Reject {
					c.Reject[k] = sorted(v)
				}
			}
			if r.RelationTypes != nil {
				c.RelationTypes = sorted(r.RelationTypes)
			}
			b, _ := json.Marshal(c) // map keys are sorted
			rs = append(rs, string(b))
		}
		canon[string(rune(typ))] = sorted(rs)
	}
	b, _ := json.Marshal(canon)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// ErrNoScope: elements: mapped needs the deployed mapping's scope (SetScope)
// before the element metadata is written.
var ErrNoScope = errors.New("osmmeta: elements: mapped needs the deployed mapping's scope")
