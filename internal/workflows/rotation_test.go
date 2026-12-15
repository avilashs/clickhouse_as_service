package workflows

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/avilashs/clickhouse_as_service/internal/engine"
)

// rotationEnv mocks every activity and records what is selected, published and revoked, in order.
func rotationEnv(t *testing.T, converges func(call int) bool) (*testsuite.TestWorkflowEnvironment, *[]string) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterActivity(&Activities{})
	steps := &[]string{}
	add := func(x string) { *steps = append(*steps, x) }
	env.OnActivity(a.MarkOperationRunning, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.IssueNextObjectCredentials, mock.Anything, "c1").Return(func(_ context.Context, _ string) (int64, error) {
		add("issue")
		return 3, nil
	})
	env.OnActivity(a.SelectObjectKeyGeneration, mock.Anything, mock.Anything).Return(func(_ context.Context, in KeyGenerationInput) error {
		add("select " + string(rune('0'+in.Gen)))
		return nil
	})
	env.OnActivity(a.PublishDesired, mock.Anything, mock.Anything).Return(func(_ context.Context, _ PublishInput) (int64, error) {
		add("publish")
		return 7, nil
	})
	waits := 0
	env.OnActivity(a.WaitForPhase, mock.Anything, mock.Anything).Return(func(_ context.Context, _ WaitInput) (engine.Health, error) {
		waits++
		if converges(waits) {
			add("ready")
			return engine.Health{Phase: engine.PhaseReady}, nil
		}
		add("not ready")
		return engine.Health{}, temporal.NewNonRetryableApplicationError("did not converge", ErrTypeTimeout, nil)
	})
	env.OnActivity(a.RevokeObjectCredentials, mock.Anything, mock.Anything).Return(func(_ context.Context, in KeyGenerationInput) error {
		add("revoke " + string(rune('0'+in.Gen)))
		return nil
	})
	env.OnActivity(a.FinishRotation, mock.Anything, mock.Anything).Return(func(_ context.Context, in FinishRotationInput) error {
		add("finish " + string(rune('0'+in.Gen)))
		return nil
	})
	env.OnActivity(a.FailRotation, mock.Anything, mock.Anything).Return(func(_ context.Context, in FailUpdateInput) error {
		if in.RolledBack {
			add("failed, rolled back")
		} else {
			add("failed, degraded")
		}
		return nil
	})
	return env, steps
}

func TestRotateRevokesOldOnlyAfterTheClusterIsHealthy(t *testing.T) {
	env, steps := rotationEnv(t, func(int) bool { return true })
	env.ExecuteWorkflow(RotateStorageCredentials, Input{OperationID: "o1", ClusterID: "c1"})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	want := "issue,select 4,publish,ready,revoke 3,finish 4"
	if got := join(*steps); got != want {
		t.Errorf("steps\n got %s\nwant %s", got, want)
	}
}

func TestRotateRollsBackAndRevokesOnlyTheNewCredentials(t *testing.T) {
	env, steps := rotationEnv(t, func(call int) bool { return call > 1 }) // the new generation never converges
	env.ExecuteWorkflow(RotateStorageCredentials, Input{OperationID: "o1", ClusterID: "c1"})
	if err := env.GetWorkflowError(); err == nil {
		t.Fatal("the rotation must fail")
	}
	want := "issue,select 4,publish,not ready,select 3,publish,ready,revoke 4,failed, rolled back"
	if got := join(*steps); got != want {
		t.Errorf("steps\n got %s\nwant %s", got, want)
	}
}

func TestRotateNeverRevokesWhenNeitherGenerationConverges(t *testing.T) {
	env, steps := rotationEnv(t, func(int) bool { return false })
	env.ExecuteWorkflow(RotateStorageCredentials, Input{OperationID: "o1", ClusterID: "c1"})
	if env.GetWorkflowError() == nil {
		t.Fatal("the rotation must fail")
	}
	for _, s := range *steps {
		if len(s) > 6 && s[:6] == "revoke" {
			t.Errorf("revoked credentials while nothing was known to run on the others: %v", *steps)
		}
	}
	if last := (*steps)[len(*steps)-1]; last != "failed, degraded" {
		t.Errorf("last step %q", last)
	}
}

func TestRotateIssueFailureChangesNothing(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterActivity(&Activities{})
	env.OnActivity(a.MarkOperationRunning, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(a.IssueNextObjectCredentials, mock.Anything, mock.Anything).Return(int64(0), temporal.NewNonRetryableApplicationError("bucket gone", ErrTypeInvalid, errors.New("x")))
	failed := false
	env.OnActivity(a.FailRotation, mock.Anything, mock.Anything).Return(func(_ context.Context, in FailUpdateInput) error {
		failed = in.RolledBack
		return nil
	})
	env.ExecuteWorkflow(RotateStorageCredentials, Input{OperationID: "o1", ClusterID: "c1"})
	if env.GetWorkflowError() == nil || !failed {
		t.Fatalf("want a failed operation with the cluster unchanged: err=%v", env.GetWorkflowError())
	}
}

func join(xs []string) string {
	out := ""
	for i, x := range xs {
		if i > 0 {
			out += ","
		}
		out += x
	}
	return out
}
