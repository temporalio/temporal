package mutationtest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

func (s *mutationSuite) TestLabeledCommandStopsDescendantsWhenContextIsCanceled() {
	ctx, cancel := context.WithCancel(s.T().Context())
	defer cancel()
	readyPath := filepath.Join(s.T().TempDir(), "ready")
	cmd := labeledCommand(ctx, "", os.Args[0], "-test.run=^TestMutationTest$/^TestLabeledCommandHelper$")
	cmd.Env = append(os.Environ(),
		"MUTATION_TEST_COMMAND_HELPER=parent",
		"MUTATION_TEST_COMMAND_READY="+readyPath,
	)
	done := make(chan error, 1)
	go func() {
		_, err := cmd.CombinedOutput()
		done <- err
	}()
	s.AwaitTrue(func() bool {
		_, err := os.Stat(readyPath)
		return err == nil
	}, time.Second, 10*time.Millisecond)

	canceledAt := time.Now()
	cancel()
	select {
	case err := <-done:
		s.Error(err)
		s.Less(time.Since(canceledAt), time.Second)
	case <-time.After(time.Second):
		s.Fail("command did not stop within the cancellation bound")
	}
}

func (s *mutationSuite) TestLabeledCommandHelper() {
	switch os.Getenv("MUTATION_TEST_COMMAND_HELPER") {
	case "parent":
		child := exec.CommandContext(s.T().Context(), os.Args[0], "-test.run=^TestMutationTest$/^TestLabeledCommandHelper$")
		child.Env = append(commandHelperEnv(), "MUTATION_TEST_COMMAND_HELPER=child")
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		s.NoError(child.Start())
		s.NoError(os.WriteFile(os.Getenv("MUTATION_TEST_COMMAND_READY"), nil, 0o644))
		<-time.After(3 * time.Second)
	case "child":
		<-time.After(3 * time.Second)
	default:
		return
	}
}

func commandHelperEnv() []string {
	env := make([]string, 0, len(os.Environ()))
	for _, variable := range os.Environ() {
		if strings.HasPrefix(variable, "MUTATION_TEST_COMMAND_HELPER=") {
			continue
		}
		env = append(env, variable)
	}
	return env
}
