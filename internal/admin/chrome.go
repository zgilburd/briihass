package admin

import (
	"fmt"
	"math"
	"strings"
	"time"

	"briihass/internal/presence"
)

// IngestHealthReporter is the optional engine surface behind the Ingest
// health pill. *presence.Engine satisfies it; an EngineHandle that does
// not (test fakes) simply renders no Ingest pill.
type IngestHealthReporter interface {
	IngestHealth() presence.IngestHealth
}

// pageChrome is what the shared header ("top" template) needs on every
// page: which nav item is current, the page title, and the bridge
// health pills. render fills it in for any page that embeds chromed.
type pageChrome struct {
	Nav    string // nav key: status | devices | zones | tunables | settings
	Title  string // <title> suffix
	Health []healthPill
	Commit string
}

// healthPill is one pill in the header. Level is "" (ok), "warn",
// "bad" or "idle" (no data yet); it becomes a CSS class.
type healthPill struct {
	Label string
	Value string
	Level string
	Title string // tooltip with detail
}

// chromed is embedded in every page struct so render can hand the
// shared header its data without each handler wiring it.
type chromed struct {
	Chrome pageChrome
}

func (c *chromed) setChrome(pc pageChrome) { c.Chrome = pc }

type chromeSetter interface{ setChrome(pageChrome) }

// pageMeta maps a template to its nav key and title.
var pageMeta = map[string]struct{ nav, title string }{
	"status.html":   {"status", "Status"},
	"devices.html":  {"devices", "Beacons"},
	"packets.html":  {"devices", "Packets"},
	"post.html":     {"devices", "POST body"},
	"zones.html":    {"zones", "Areas"},
	"tunables.html": {"tunables", "Tuning"},
	"settings.html": {"settings", "Settings"},
}

// pageChrome builds the header data for template name.
func (s *Server) pageChrome(name string) pageChrome {
	m := pageMeta[name]
	return pageChrome{
		Nav:    m.nav,
		Title:  m.title,
		Health: s.healthPills(),
		Commit: s.opts.BuildCommit,
	}
}

// healthPills renders Ingest, MQTT and Gateways. Each pill is omitted
// when its source is not wired.
func (s *Server) healthPills() []healthPill {
	var out []healthPill
	if r, ok := s.opts.Engine.(IngestHealthReporter); ok {
		out = append(out, ingestPill(r.IngestHealth()))
	}
	if s.opts.MQTT != nil {
		st := s.opts.MQTT()
		p := healthPill{Label: "MQTT", Value: "connected",
			Title: fmt.Sprintf("Queue %d of %d, %d published, %d errors, %d dropped",
				st.QueueDepth, st.QueueCapacity, st.PublishOK, st.PublishErr, st.Dropped)}
		if !st.Connected {
			p.Value, p.Level = "disconnected", "bad"
		}
		out = append(out, p)
	}
	if s.opts.Heartbeat != nil {
		out = append(out, gatewaysPill(s.opts.Heartbeat()))
	}
	return out
}

func ingestPill(h presence.IngestHealth) healthPill {
	since := fmtDuration(h.SinceLastPOST)
	if !h.ReceivedSinceStart {
		// SinceLastPOST is then time since start, not since a POST.
		return healthPill{Label: "Ingest", Value: "no POST since start, " + since, Level: "warn",
			Title: "No /ingest POST received since the bridge started " + since + " ago"}
	}
	p := healthPill{Label: "Ingest", Value: "receiving", Title: "Last /ingest POST " + since + " ago"}
	switch {
	case h.Outage || h.Frozen:
		p.Value, p.Level = "silent "+since, "warn"
	case h.Catchup:
		p.Value, p.Level = "catching up, "+fmtDuration(h.CatchupLeft)+" left", "warn"
	case h.StartupCatchup:
		p.Value, p.Level = "starting, "+fmtDuration(h.StartupLeft)+" left", "warn"
	}
	return p
}

func gatewaysPill(online, offline []string) healthPill {
	total := len(online) + len(offline)
	p := healthPill{Label: "Gateways"}
	switch {
	case total == 0:
		p.Value, p.Level = "no heartbeat yet", "idle"
	case len(offline) > 0:
		p.Value, p.Level = fmt.Sprintf("%d of %d online", len(online), total), "warn"
		p.Title = "Offline: " + strings.Join(offline, ", ")
	default:
		p.Value = fmt.Sprintf("%d of %d online", len(online), total)
		p.Title = "Online: " + strings.Join(online, ", ")
	}
	return p
}

// fmtDuration renders a short human duration: "0.4 s", "47 s",
// "3 min 12 s", "2 h 5 min".
func fmtDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	sec := d.Seconds()
	switch {
	case sec < 10:
		return fmt.Sprintf("%.1f s", math.Floor(sec*10)/10)
	case sec < 60:
		return fmt.Sprintf("%d s", int(sec))
	case sec < 3600:
		m, s := int(sec)/60, int(sec)%60
		if s == 0 {
			return fmt.Sprintf("%d min", m)
		}
		return fmt.Sprintf("%d min %d s", m, s)
	default:
		h, m := int(sec)/3600, (int(sec)%3600)/60
		if m == 0 {
			return fmt.Sprintf("%d h", h)
		}
		return fmt.Sprintf("%d h %d min", h, m)
	}
}
