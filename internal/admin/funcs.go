package admin

import (
	"fmt"
	"html/template"
	"strconv"
	"strings"
	"time"
)

// templateFuncs is the function map available inside templates.
var templateFuncs = template.FuncMap{
	"fmtTime": func(t time.Time) string {
		if t.IsZero() {
			return "—"
		}
		return t.UTC().Format(time.RFC3339)
	},
	// ago renders seconds as a short duration ("0.4 s", "3 min 12 s").
	"ago": func(s float64) string {
		return fmtDuration(time.Duration(s * float64(time.Second)))
	},
	// dbm formats a signal level with a typographic minus sign.
	"dbm": func(v any, prec int) string {
		switch x := v.(type) {
		case int:
			return formatDbm(float64(x), prec)
		case float64:
			return formatDbm(x, prec)
		default:
			return fmt.Sprint(v) // unexpected type: show it, don't fake 0
		}
	},
	// thousands groups digits: 48211 -> "48,211".
	"thousands": func(n int64) string {
		s := strconv.FormatInt(n, 10)
		neg := strings.HasPrefix(s, "-")
		s = strings.TrimPrefix(s, "-")
		for i := len(s) - 3; i > 0; i -= 3 {
			s = s[:i] + "," + s[i:]
		}
		if neg {
			s = "-" + s
		}
		return s
	},
	"fmtFloat": func(f float64) string {
		return fmt.Sprintf("%.2f", f)
	},
	"fmtAge": func(s float64) string {
		if s < 0 {
			return "—"
		}
		if s < 60 {
			return fmt.Sprintf("%.1fs", s)
		}
		return fmt.Sprintf("%.1fm", s/60)
	},
	// derefFloat / derefInt unwrap *T from override pointers so
	// templates can render them without choking on nil. Returns ""
	// for nil so the form input is empty (meaning "inherit default").
	"derefFloat": func(p *float64) string {
		if p == nil {
			return ""
		}
		return fmt.Sprintf("%v", *p)
	},
	"derefInt": func(p *int) string {
		if p == nil {
			return ""
		}
		return fmt.Sprintf("%d", *p)
	},
	"deref64": func(p *int64) int64 {
		if p == nil {
			return 0
		}
		return *p
	},
}

// formatDbm formats a signal level with a typographic minus sign and no
// "−0". Shared by the dbm template func and the Tuning chart text.
func formatDbm(f float64, prec int) string {
	s := strconv.FormatFloat(f, 'f', prec, 64)
	if strings.Trim(s, "-0.") == "" {
		s = strings.TrimPrefix(s, "-")
	}
	if strings.HasPrefix(s, "-") {
		s = "\u2212" + s[1:]
	}
	return s
}
