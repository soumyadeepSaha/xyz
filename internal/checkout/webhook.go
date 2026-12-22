package checkout

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"sort"
	"strings"

	"github.com/google/uuid"
)

// ParseWebhook reads a payment webhook whose signature is already verified. Providers agree on the facts (which
// order, paid or not, event id) but not on the names or the nesting: {type, data:{order_id}}, {event, order_id},
// {orderId, status}, Razorpay's payload.payment.entity.notes... So each fact is looked up by name, ignoring case
// and underscores, and the one closest to the top wins.
func ParseWebhook(raw []byte) (WebhookEvent, error) {
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return WebhookEvent{}, err
	}
	fields := flatten(body)
	find := func(ok func(string) bool, names ...string) string {
		for _, f := range fields {
			if s, _ := f.value.(string); s != "" && slices.Contains(names, f.name) && (ok == nil || ok(s)) {
				return s
			}
		}
		return ""
	}
	known := func(s string) bool { return outcome(s) != "" }
	isUUID := func(s string) bool { return uuid.Validate(s) == nil }
	isPayment := func(s string) bool { return strings.HasPrefix(s, "pay_") }

	kinds, states := []string{"type", "event", "eventtype", "eventname"}, []string{"status", "paymentstatus", "state", "result"}
	kind := firstOf(find(known, kinds...), find(nil, kinds...))
	state := firstOf(find(known, states...), find(nil, states...))
	ev := WebhookEvent{
		Type: kind,
		// Our order ids are UUIDs; a provider may send its own order number next to ours.
		OrderID:       firstOf(find(isUUID, "orderid", "merchantorderid", "clientreferenceid"), find(nil, "orderid", "merchantorderid")),
		PaymentID:     firstOf(find(nil, "paymentid"), find(isPayment, "id")),
		EventID:       find(nil, "eventid"),
		FailureReason: find(nil, "failurereason", "failuremessage", "errordescription", "reason"),
	}
	switch r := firstOf(outcome(kind), outcome(state)); r {
	case paid, notPaid:
		ev.Type = r
	default:
		ev.Type = firstOf(kind, "payment."+state)
	}
	if id, _ := body["id"].(string); id != "" && !isPayment(id) { // the envelope's own id names the event
		ev.EventID = id
	}
	if ev.EventID == "" { // no event id: an identical resend must still count as a duplicate
		h := sha256.Sum256(raw)
		ev.EventID = hex.EncodeToString(h[:])
	}
	for _, f := range fields {
		if n, ok := f.value.(float64); ok && f.name == "amountpaise" {
			v := int32(n)
			ev.AmountPaise = &v
			break
		}
	}
	return ev, nil
}

const paid, notPaid, unrelated = "payment.succeeded", "payment.failed", "unrelated"

// outcome maps the many words for "paid" and "not paid" to this saga's two. "unrelated" is an event that must
// not settle the order whatever else the body says (a refund that "succeeded", a payment only authorized);
// "" says nothing either way.
func outcome(s string) string {
	s = strings.ToLower(s)
	for _, w := range []string{"refund", "dispute", "created", "pending", "processing", "authorized", "authorised"} {
		if strings.Contains(s, w) {
			return unrelated
		}
	}
	switch s[strings.LastIndexAny(s, "._-: ")+1:] {
	case "succeeded", "success", "successful", "paid", "captured", "completed", "confirmed":
		return paid
	case "failed", "failure", "declined", "rejected", "cancelled", "canceled", "expired":
		return notPaid
	}
	return ""
}

type field struct {
	name  string // lower case, without _ or -
	value any
}

// flatten lists every field of a JSON object, outermost level first and by name within a level, so the same body
// always gives the same answer.
func flatten(top map[string]any) []field {
	clean := strings.NewReplacer("_", "", "-", "")
	var out []field
	for level := []map[string]any{top}; len(level) > 0; {
		var next []map[string]any
		for _, m := range level {
			keys := make([]string, 0, len(m))
			for k := range m {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if inner, ok := m[k].(map[string]any); ok {
					next = append(next, inner)
				} else {
					out = append(out, field{clean.Replace(strings.ToLower(k)), m[k]})
				}
			}
		}
		level = next
	}
	return out
}

func firstOf(xs ...string) string {
	for _, x := range xs {
		if x != "" {
			return x
		}
	}
	return ""
}
