package ops

import "time"

// teamTime writes times the way the on-call team says them ("20:03:51 IST"). Logs and metrics are stored in UTC;
// only the answers are converted.
type teamTime struct{ loc *time.Location }

func newTeamTime(tz string) teamTime {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		loc = time.UTC
	}
	return teamTime{loc}
}

func (t teamTime) at(x time.Time, layout string) string { return x.In(t.loc).Format(layout) }

// span is a window such as "22 Dec, 20:02 to 20:06 IST".
func (t teamTime) span(w Window) string {
	return t.at(w.From, "2 Jan, 15:04") + " to " + t.at(w.To, "15:04 MST")
}

// log converts a log line's UTC timestamp; anything unexpected is shown as it is.
func (t teamTime) log(ts, layout string) string {
	x, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return ts
	}
	return t.at(x, layout)
}
