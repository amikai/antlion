package netconftest_test

import (
	"testing"

	"github.com/amikai/antlion/netconftest"
)

func TestDatastoreRefEmptyVsMultipleErrorTags(t *testing.T) {
	srv := netconftest.NewServer(t)
	c := dial(t, srv)
	c.hello(netconftest.CapBase11)

	emptyReply := c.rpc(`<get-config><source/></get-config>`)
	if len(emptyReply.Errors) != 1 || emptyReply.Errors[0].Tag != string(netconftest.ErrorTagMissingElement) {
		t.Fatalf("empty <source/> reply = %+v, want missing-element", emptyReply.Errors)
	}

	multiReply := c.rpc(`<get-config><source><running/><candidate/></source></get-config>`)
	if len(multiReply.Errors) != 1 || multiReply.Errors[0].Tag != string(netconftest.ErrorTagBadElement) {
		t.Fatalf("multi <source> reply = %+v, want bad-element", multiReply.Errors)
	}
}

func TestBuiltinOpsRejectStrayCharData(t *testing.T) {
	srv := netconftest.NewServer(t)
	c := dial(t, srv)
	c.hello(netconftest.CapBase11)

	for _, tc := range []struct {
		name string
		rpc  string
	}{
		{"discard-changes", `<discard-changes>unexpected</discard-changes>`},
		{"get-config", `<get-config>unexpected<source><running/></source></get-config>`},
		{"close-session", `<close-session>unexpected</close-session>`},
	} {
		rep := c.rpc(tc.rpc)
		if len(rep.Errors) != 1 || rep.Errors[0].Tag != string(netconftest.ErrorTagInvalidValue) {
			t.Fatalf("%s accepted stray char data: %+v", tc.name, rep.Errors)
		}
	}
}
