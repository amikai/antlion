package explore_test

import (
	"fmt"
	"testing"

	"github.com/amikai/antlion/wiretest/explore"
)

func ExampleExplore() {
	var t testing.T
	rep := explore.Explore(&t, func(x *explore.T) {
		recovered := x.Goal("recovered-from-fault")

		written := false
		acknowledged := false
		for range 3 {
			switch x.RunOp("op:write", func() { written = true }) {
			case explore.OpPass:
				acknowledged = true
			case explore.OpFailBefore, explore.OpFailAfter:
				recovered.Reach()
			}
			if acknowledged {
				break
			}
		}
		if !written || !acknowledged {
			x.Fatal("write did not converge")
		}
	})

	fmt.Printf("runs=%d replay=%v recovered=%v\n",
		rep.Runs,
		rep.Replay,
		rep.Sometimes["recovered-from-fault"].TrueCount > 0,
	)
	// Output:
	// runs=7 replay=false recovered=true
}

func ExampleReplay() {
	var t testing.T
	rep := explore.Replay(&t, "op:write@1=fail-after,op:write@2=fail-before", func(x *explore.T) {
		commits := 0
		seenTx := false
		for range 3 {
			act := x.RunOp("op:write", func() {
				if !seenTx {
					seenTx = true
					commits++
				}
			})
			if act == explore.OpPass {
				break
			}
		}
		if commits != 1 {
			x.Fatalf("commits = %d, want 1", commits)
		}
	})

	fmt.Printf("runs=%d replay=%v\n", rep.Runs, rep.Replay)
	// Output:
	// runs=1 replay=true
}
