package admin

import (
	"os"
	"regexp"
	"testing"
)

// A stray or missing brace silently drops the rules after it (the
// browser folds it into the next selector), which Go tests can't see.
func TestStyleCSSBracesBalance(t *testing.T) {
	b, err := os.ReadFile("static/style.css")
	if err != nil {
		t.Fatal(err)
	}
	css := regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(string(b), "")
	depth := 0
	line := 1
	for _, c := range css {
		switch c {
		case '\n':
			line++
		case '{':
			depth++
		case '}':
			depth--
			if depth < 0 {
				t.Fatalf("unbalanced '}' near line %d (comment-stripped)", line)
			}
		}
	}
	if depth != 0 {
		t.Fatalf("%d unclosed '{' in style.css", depth)
	}
}
