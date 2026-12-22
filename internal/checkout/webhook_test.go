package checkout

import (
	"strings"
	"testing"
)

const order = "7d9f3c1e-2b61-4f0a-9a55-0c1d2e3f4a5b"

func TestParseWebhookFormats(t *testing.T) {
	for name, c := range map[string]struct{ body, typ, payment, event string }{
		"ours":              {`{"id":"evt_1","type":"payment.succeeded","created":1,"data":{"payment_id":"pay_1","order_id":"$O","amount_paise":49900,"status":"succeeded"}}`, paid, "pay_1", "evt_1"},
		"ours, declined":    {`{"id":"evt_1","type":"payment.failed","data":{"payment_id":"pay_1","order_id":"$O","status":"failed","failure_reason":"card_declined"}}`, notPaid, "pay_1", "evt_1"},
		"event":             {`{"id":"evt_1","event":"payment.succeeded","order_id":"$O"}`, paid, "", "evt_1"},
		"event + data":      {`{"id":"evt_1","event":"payment.failed","data":{"order_id":"$O"}}`, notPaid, "", "evt_1"},
		"event_type":        {`{"event_id":"evt_1","event_type":"PAYMENT_SUCCESS","order_id":"$O"}`, paid, "", "evt_1"},
		"camelCase":         {`{"eventId":"evt_1","type":"payment.completed","orderId":"$O","paymentId":"pay_1"}`, paid, "pay_1", "evt_1"},
		"status only":       {`{"event_id":"evt_1","order_id":"$O","status":"SUCCESS"}`, paid, "", "evt_1"},
		"status, not paid":  {`{"event_id":"evt_1","order_id":"$O","status":"declined"}`, notPaid, "", "evt_1"},
		"vague type":        {`{"event_id":"evt_1","type":"payment.updated","data":{"order_id":"$O","status":"paid"}}`, paid, "", "evt_1"},
		"event is an id":    {`{"event":"evt_1","event_id":"evt_1","type":"payment.succeeded","order_id":"$O"}`, paid, "", "evt_1"},
		"stripe":            {`{"id":"evt_1","type":"payment_intent.succeeded","data":{"object":{"id":"pi_1","status":"succeeded","metadata":{"order_id":"$O"}}}}`, paid, "", "evt_1"},
		"razorpay":          {`{"event":"payment.captured","event_id":"evt_1","payload":{"payment":{"entity":{"id":"pay_1","type":"card","order_id":"order_9A33","status":"captured","notes":{"order_id":"$O"}}}}}`, paid, "pay_1", "evt_1"},
		"refund succeeded":  {`{"id":"evt_1","type":"refund.updated","data":{"order_id":"$O","status":"succeeded"}}`, "refund.updated", "", "evt_1"},
		"only authorized":   {`{"id":"evt_1","type":"payment.authorized","data":{"order_id":"$O","status":"success"}}`, "payment.authorized", "", "evt_1"},
		"our refund notice": {`{"id":"evt_1","type":"payment.refunded","data":{"payment_id":"pay_1","order_id":"$O","status":"refunded"}}`, "payment.refunded", "pay_1", "evt_1"},
	} {
		ev, err := ParseWebhook([]byte(strings.ReplaceAll(c.body, "$O", order)))
		if err != nil || ev.Type != c.typ || ev.OrderID != order || ev.PaymentID != c.payment || ev.EventID != c.event {
			t.Errorf("%s: got %+v, %v", name, ev, err)
		}
	}
}

func TestParseWebhookWithoutAnEventID(t *testing.T) {
	// The payment's id must not stand in for the event's: authorized and captured share it, and the second would
	// be dropped as a duplicate.
	a, _ := ParseWebhook([]byte(`{"id":"pay_1","order_id":"` + order + `","status":"authorized"}`))
	b, _ := ParseWebhook([]byte(`{"id":"pay_1","order_id":"` + order + `","status":"captured"}`))
	again, _ := ParseWebhook([]byte(`{"id":"pay_1","order_id":"` + order + `","status":"captured"}`))
	if a.EventID == b.EventID || b.EventID != again.EventID || len(b.EventID) != 64 {
		t.Fatalf("event ids: %q, %q, %q", a.EventID, b.EventID, again.EventID)
	}
	if b.Type != paid || b.PaymentID != "pay_1" {
		t.Fatalf("got %+v", b)
	}
	if _, err := ParseWebhook([]byte(`not json`)); err == nil {
		t.Fatal("not JSON must be an error")
	}
}
