package admin

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"briihass/internal/config"
)

// tuneField describes one presence tunable for the Tuning page: the plain
// label first, the config key second, the unit beside the input.
type tuneField struct {
	Key   string // config key, e.g. grace_period_s (form name suffix)
	Label string
	Short string // compact label for the override grid
	Unit  string
	Help  string
	Step  string
	Min   string
	Max   string
}

// Groups of the per-beacon tunables, in page order.
var (
	quietFields = []tuneField{
		{Key: "grace_period_s", Label: "Grace period", Short: "Grace period", Unit: "s", Min: "0",
			Help: "After a sighting, the smoothed signal holds steady for this long before it starts to decay."},
		{Key: "decay_rate_db_per_s", Label: "Decay rate", Short: "Decay rate", Unit: "dB/s", Step: "any", Min: "0",
			Help: "How fast the signal falls once the grace period is over."},
		{Key: "presence_floor_dbm", Label: "Presence floor", Short: "Presence floor", Unit: "dBm", Min: "-127", Max: "0",
			Help: "An AP stops counting a beacon as present when its decayed signal falls below this."},
		{Key: "t_away_max_s", Label: "Longest silence", Short: "Longest silence", Unit: "s", Min: "1",
			Help: "After this much total silence the beacon is not_home, however strong it was. The hold after arrival still applies."},
		{Key: "alpha", Label: "Smoothing", Short: "Smoothing", Step: "any", Min: "0", Max: "1",
			Help: "Weight of each new reading, from 0 to 1. Higher follows the newest reading more closely. Lower rides out noise."},
	}
	arrivalFields = []tuneField{
		{Key: "sticky_after_arrival_s", Label: "Hold after arrival", Short: "Hold after arrival", Unit: "s", Min: "0",
			Help: "Once a beacon arrives, it cannot go back to not_home for this long. This keeps a car home while it moves through weak spots on the way in. 0 turns it off."},
		{Key: "hysteresis_db", Label: "Margin to change area", Short: "Margin to change area", Unit: "dB", Step: "any", Min: "0",
			Help: "Another AP has to hear the beacon this much better before the area changes."},
		{Key: "confirm_count", Label: "Sightings to confirm an area change", Short: "Sightings to confirm", Min: "1",
			Help: "That many sightings in a row must agree. Arrivals are never delayed by this."},
	}
)

// allTuneFields is the override-grid order.
var allTuneFields = append(append([]tuneField{}, quietFields...), arrivalFields...)

// tuneValue renders one field's value from a Resolved (or Defaults) view.
func tuneValue(r config.Resolved, key string) string {
	switch key {
	case "alpha":
		return fmtNum(r.Alpha)
	case "grace_period_s":
		return strconv.Itoa(r.GracePeriodS)
	case "decay_rate_db_per_s":
		return fmtNum(r.DecayRateDbPerS)
	case "presence_floor_dbm":
		return strconv.Itoa(r.PresenceFloorDbm)
	case "t_away_max_s":
		return strconv.Itoa(r.TAwayMaxS)
	case "sticky_after_arrival_s":
		return strconv.Itoa(r.StickyAfterArrivalS)
	case "hysteresis_db":
		return fmtNum(r.HysteresisDb)
	case "confirm_count":
		return strconv.Itoa(r.ConfirmCount)
	}
	return ""
}

// overrideValue renders a beacon's override for key ("" when it inherits).
func overrideValue(o config.Overrides, key string) string {
	switch key {
	case "alpha":
		return optF(o.Alpha)
	case "grace_period_s":
		return optI(o.GracePeriodS)
	case "decay_rate_db_per_s":
		return optF(o.DecayRateDbPerS)
	case "presence_floor_dbm":
		return optI(o.PresenceFloorDbm)
	case "t_away_max_s":
		return optI(o.TAwayMaxS)
	case "sticky_after_arrival_s":
		return optI(o.StickyAfterArrivalS)
	case "hysteresis_db":
		return optF(o.HysteresisDb)
	case "confirm_count":
		return optI(o.ConfirmCount)
	}
	return ""
}

func optF(p *float64) string {
	if p == nil {
		return ""
	}
	return fmtNum(*p)
}

func optI(p *int) string {
	if p == nil {
		return ""
	}
	return strconv.Itoa(*p)
}

// fmtNum prints a float without trailing zeros ("2", "0.4", "4.5").
func fmtNum(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

// defaultsResolved views the Defaults block as a Resolved.
func defaultsResolved(t *config.Tunables) config.Resolved {
	return (&config.Tunables{Defaults: t.Defaults}).ResolveFor("")
}

// tuneInput is one rendered input on the Tuning page.
type tuneInput struct {
	tuneField
	ID          string
	Name        string
	Value       string
	Placeholder string
	Set         bool // an override is pinned
}

type tuneOverride struct {
	Name    string
	Summary string
	Inputs  []tuneInput
}

// defaultInputs renders a group of default fields.
func defaultInputs(fields []tuneField, def config.Resolved) []tuneInput {
	out := make([]tuneInput, 0, len(fields))
	for _, f := range fields {
		out = append(out, tuneInput{tuneField: f, ID: "default_" + f.Key, Name: "default_" + f.Key, Value: tuneValue(def, f.Key)})
	}
	return out
}

// beaconOverrides renders each beacon's override grid with the inherited
// default as the placeholder and a summary of what is pinned.
func beaconOverrides(t *config.Tunables, names []string) []tuneOverride {
	def := defaultsResolved(t)
	out := make([]tuneOverride, 0, len(names))
	for _, name := range names {
		o := t.Beacons[name]
		ov := tuneOverride{Name: name}
		var set []string
		for _, f := range allTuneFields {
			v := overrideValue(o, f.Key)
			in := tuneInput{tuneField: f, ID: "beacon_" + name + "_" + f.Key, Name: "beacon_" + name + "_" + f.Key,
				Value: v, Placeholder: tuneValue(def, f.Key), Set: v != ""}
			if in.Set {
				desc := strings.ToLower(f.Short) + " " + v
				if f.Unit != "" {
					desc += " " + f.Unit
				}
				set = append(set, desc)
			}
			ov.Inputs = append(ov.Inputs, in)
		}
		switch len(set) {
		case 0:
			ov.Summary = "Uses the defaults"
		case 1:
			ov.Summary = "1 override: " + set[0]
		default:
			ov.Summary = fmt.Sprintf("%d overrides: %s", len(set), strings.Join(set, ", "))
		}
		out = append(out, ov)
	}
	return out
}

// decayChart is the server-rendered "What these values do" chart: signal
// (dBm) against seconds since the last sighting, on the same -100..-40
// scale as the Status tracks. The page script recomputes it live from
// the inputs with the same math (see tunables.html; keep them in step).
type decayChart struct {
	ExampleDbm int
	Valid      bool // false: the example starts below the floor; no geometry
	// Geometry, in SVG user units (viewBox 0 0 360 210).
	Curve    string // polyline points
	Area     string // polygon points
	FloorY   float64
	MaxX     float64
	DotX     float64
	DotY     float64
	LabelX   float64
	LabelY   float64
	EndLabel string
	XTicks   []chartTick
	YTicks   []chartTick
	Readout  string
	Floor    int
	TAway    int
}

type chartTick struct {
	Pos   float64
	Label string
}

const (
	chartW, chartH                 = 360.0, 210.0
	chartL, chartR, chartT, chartB = 44.0, 12.0, 14.0, 34.0
	chartYLo, chartYHi             = -100.0, -40.0
	defaultChartExample            = -70
	chartMinXSpan                  = 40.0
	chartMaxTicks                  = 6
)

// chartTickSteps are the candidate x-axis steps, in seconds.
var chartTickSteps = []float64{10, 20, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200, 21600, 43200, 86400}

// chartXAxis picks the tick step (at most chartMaxTicks intervals) and
// the axis end for a curve that ends at tEnd with the limit at tmax.
func chartXAxis(tEnd, tmax float64) (xMax, step float64) {
	span := math.Max(chartMinXSpan, math.Max(tmax, tEnd)+5)
	step = 0
	for _, st := range chartTickSteps {
		if math.Ceil(span/st) <= chartMaxTicks {
			step = st
			break
		}
	}
	if step == 0 { // beyond the list: whole days
		step = math.Ceil(span/chartMaxTicks/86400) * 86400
	}
	return math.Ceil(span/step) * step, step
}

// newDecayChart computes the chart for a beacon last heard at ex dBm.
// Decay 0 is valid (the signal never falls; only t_away_max_s ends
// presence). An AP counts while eff >= floor, so ex == floor is present
// through the grace period; only ex < floor never counts.
func newDecayChart(r config.Resolved, ex int) decayChart {
	c := decayChart{ExampleDbm: ex, Floor: r.PresenceFloorDbm, TAway: r.TAwayMaxS}
	for d := chartYHi; d >= chartYLo; d -= 20 {
		c.YTicks = append(c.YTicks, chartTick{chartY(d), formatDbm(d, 0)})
	}
	grace, decay, floor, tmax := float64(r.GracePeriodS), r.DecayRateDbPerS, float64(r.PresenceFloorDbm), float64(r.TAwayMaxS)
	exf := float64(ex)
	if exf < floor {
		c.Readout = fmt.Sprintf("A beacon heard at %s dBm is below the %s dBm floor, so it never counts as present.", formatDbm(float64(ex), 0), formatDbm(float64(r.PresenceFloorDbm), 0))
		return c
	}
	c.Valid = true
	tDrop := math.Inf(1)
	if decay > 0 {
		tDrop = grace + (exf-floor)/decay
	}
	tEnd := math.Min(tDrop, tmax)
	yEnd := floor
	if tDrop > tmax {
		yEnd = exf - decay*math.Max(0, tmax-grace)
	}
	xMax, step := chartXAxis(tEnd, tmax)
	X := func(t float64) float64 { return round1(chartL + t/xMax*(chartW-chartL-chartR)) }

	g2 := math.Min(grace, tEnd)
	pts := [][2]float64{{0, exf}, {g2, exf}, {tEnd, yEnd}}
	var curve, area []string
	for _, p := range pts {
		curve = append(curve, fmt.Sprintf("%v,%v", X(p[0]), chartY(p[1])))
		area = append(area, fmt.Sprintf("%v,%v", X(p[0]), chartY(math.Max(p[1], floor))))
	}
	area = append(area, fmt.Sprintf("%v,%v", X(tEnd), chartY(floor)), fmt.Sprintf("%v,%v", X(0), chartY(floor)))
	c.Curve, c.Area = strings.Join(curve, " "), strings.Join(area, " ")
	c.FloorY, c.MaxX = chartY(floor), X(tmax)
	c.DotX, c.DotY = X(tEnd), chartY(yEnd)
	c.LabelX = math.Min(c.DotX+8, chartW-chartR-40)
	c.LabelY = c.DotY - 9
	c.EndLabel = r10(tEnd) + " s"
	for t := 0.0; t <= xMax; t += step {
		c.XTicks = append(c.XTicks, chartTick{X(t), fmtNum(t)})
	}
	switch {
	case decay <= 0:
		c.Readout = fmt.Sprintf("With no decay the signal never falls, so a beacon last heard at %s dBm stays present at that AP until the longest-silence limit ends it at %s s.",
			formatDbm(float64(ex), 0), fmtNum(tmax))
	case tDrop <= tmax:
		c.Readout = fmt.Sprintf("A beacon last heard at %s dBm stops counting as present at that AP after %s s of silence: %s s of grace, then %s s of decay to the floor.",
			formatDbm(float64(ex), 0), r10(tEnd), fmtNum(grace), r10(tDrop-grace))
	default:
		c.Readout = fmt.Sprintf("A beacon last heard at %s dBm would take %s s to decay to the floor, so the longest-silence limit ends it first at %s s.",
			formatDbm(float64(ex), 0), r10(tDrop), fmtNum(tmax))
	}
	return c
}

// chartY maps dBm to the y axis, clamped to the plot so a floor or
// example off the fixed scale stays visible at its edge.
func chartY(d float64) float64 {
	d = math.Max(chartYLo, math.Min(chartYHi, d))
	return round1(chartT + (chartYHi-d)/(chartYHi-chartYLo)*(chartH-chartT-chartB))
}

func r10(v float64) string { return fmtNum(math.Round(v*10) / 10) }

func round1(v float64) float64 { return math.Round(v*10) / 10 }
