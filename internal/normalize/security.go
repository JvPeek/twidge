package normalize

import (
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
			`<\s*script\b[^>]*>[\s\S]*?<\s*/\s*script\s*>|` +
			`<\s*/?\s*script\b|` +
			`<\s*(iframe|object|embed|svg)\b[^>]*(on\w+\s*=|src\s*=)|` +
			`\bon(error|load|click|mouseover)\s*=\s*[^\s]*|` +
			`javascript:\s*[^\s]*` +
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
// If any pattern matches, it returns a sanitized message text and SecurityInfo metadata.
func InspectAndSanitizeChat(text string) (string, *SecurityInfo) {
	if text == "" {
		return text, nil
	}

	candidates := []string{text}
	if unescaped, err := url.QueryUnescape(text); err == nil && unescaped != text {
		candidates = append(candidates, unescaped)
	}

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

func sanitizeText(text string) string {
	clean := text
	if unescaped, err := url.QueryUnescape(text); err == nil && unescaped != text {
		// Also neutralize URL-encoded SQLi/XSS payloads if they triggered detection.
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
