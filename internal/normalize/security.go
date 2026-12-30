package normalize

import (
	"html"
	"net/url"
	"regexp"
	"strings"
)

// SecurityInfo describes detected injection/exploit patterns on a chat message.
type SecurityInfo struct {
	HackAttempt  bool     `json:"hack_attempt"`
	Patterns     []string `json:"patterns,omitempty"`
	OriginalText string   `json:"original_text,omitempty"`
}

type attackRule struct {
	name string
	re   *regexp.Regexp
}

var attackRules = []attackRule{
	{
		name: "xss",
		re: regexp.MustCompile(`(?i)(` +
			`<\s*/*\s*script[\s/>]|` +
			`<\s*script\b[^>]*>[\s\S]*?<\s*/\s*script\s*>|` +
			`<\s*(iframe|object|embed|svg|math|body|meta|base|link|form|details|marquee)\b[^>]*>|` +
			`<\s*(img|video|audio|source|input|a)\b[^>]*(on[a-z]+\s*=|(?:src|href|data|poster|formaction)\s*=\s*['"\s]*(?:javascript|vbscript|data:text/html))|` +
			`\bon(error|load|click|dblclick|mouseover|mouseenter|focus|blur|toggle|start|animationstart|transitionend|pointerenter|auxclick)\s*=|` +
			`j\s*a\s*v\s*a\s*s\s*c\s*r\s*i\s*p\s*t\s*:|` +
			`v\s*b\s*s\s*c\s*r\s*i\s*p\s*t\s*:|` +
			`data:\s*text/html|` +
			`expression\s*\(` +
			`)`),
	},
	{
		name: "sqli",
		re: regexp.MustCompile(`(?i)(` +
			`('|"|;|\))\s*(or|and)\s+('[^']*'|\d+)\s*=\s*('[^']*'|\d+)|` +
			`union\s+(all\s+)?select\b[^;]*|` +
			`;\s*(drop|delete|truncate|alter|insert|update)\s+(table|from|into|database)\b[^;]*|` +
			`\b(benchmark|sleep|pg_sleep|randomblob|load_file)\s*\([^)]*\)|` +
			`\bwaitfor\s+delay\b[^;]*|` +
			`\b(sqlite_master|information_schema)\b|` +
			`('|"|;|\))\s*--|` +
			`/\*[\s\S]*?\*/|` +
			`\bxp_cmdshell\b` +
			`)`),
	},
	{
		name: "code_injection",
		re: regexp.MustCompile(`(?i)('|"|;)\s*(return\s+(true|false)|var\s+\w+\s*=|eval\s*\(|require\s*\()`),
	},
}

// InspectAndSanitizeChat checks a chat message for XSS, SQLi, or code injection patterns.
// It inspects raw, URL-decoded, HTML-entity-decoded, and control-char-stripped variants
// to catch OWASP XSS filter evasion techniques.
func InspectAndSanitizeChat(text string) (string, *SecurityInfo) {
	if text == "" {
		return text, nil
	}

	candidates := buildCandidates(text)

	var matched []string
	seen := make(map[string]bool)
	for _, c := range candidates {
		for _, rule := range attackRules {
			if rule.re.MatchString(c) && !seen[rule.name] {
				seen[rule.name] = true
				matched = append(matched, rule.name)
			}
		}
	}
	if len(matched) == 0 {
		return text, nil
	}

	clean := sanitizeText(text)
	return clean, &SecurityInfo{
		HackAttempt:  true,
		Patterns:     matched,
		OriginalText: text,
	}
}

func buildCandidates(text string) []string {
	candidates := []string{text}
	if unescaped, err := url.QueryUnescape(text); err == nil && unescaped != text {
		candidates = append(candidates, unescaped)
	}
	htmlDecoded := html.UnescapeString(text)
	if htmlDecoded != text {
		candidates = append(candidates, htmlDecoded)
	}
	stripped := stripControlAndBreaks(htmlDecoded)
	if stripped != htmlDecoded && stripped != text {
		candidates = append(candidates, stripped)
	}
	return candidates
}

func stripControlAndBreaks(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == 0 || r == '\t' || r == '\n' || r == '\r' || (r > 0 && r < 0x20) {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func sanitizeText(text string) string {
	clean := text
	if unescaped, err := url.QueryUnescape(text); err == nil && unescaped != text {
		for _, rule := range attackRules {
			if rule.re.MatchString(unescaped) {
				clean = unescaped
				break
			}
		}
	}
	for _, rule := range attackRules {
		clean = rule.re.ReplaceAllString(clean, "[filtered:"+rule.name+"]")
	}
	clean = strings.ReplaceAll(clean, "<", "&lt;")
	clean = strings.ReplaceAll(clean, ">", "&gt;")
	return strings.TrimSpace(clean)
}
