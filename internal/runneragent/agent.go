package runneragent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"sync"
)

// Run serves one or more tasks over stdin/stdout. The framing stream is kept
// separate from child output; child output is always carried in Log frames.
func Run(ctx context.Context, in io.Reader, out io.Writer) error {
	encMu := sync.Mutex{}
	enc := json.NewEncoder(out)
	send := func(f Frame) error {
		encMu.Lock()
		defer encMu.Unlock()
		return enc.Encode(f)
	}
	if err := send(Frame{Type: Hello, Version: Version}); err != nil {
		return err
	}

	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	var cancel context.CancelFunc
	for scanner.Scan() {
		var f Frame
		if err := json.Unmarshal(scanner.Bytes(), &f); err != nil {
			_ = send(Frame{Type: Error, Error: "invalid frame"})
			continue
		}
		switch f.Type {
		case Start:
			if cancel != nil {
				_ = send(Frame{Type: Error, ID: f.ID, Error: "task already running"})
				continue
			}
			taskCtx, stop := context.WithCancel(ctx)
			cancel = stop
			go func(task Frame, taskCtx context.Context) {
				code, err := runTask(taskCtx, task, func(stream, data string) error {
					return send(Frame{Type: Log, ID: task.ID, Stream: stream, Data: data})
				})
				if err != nil && taskCtx.Err() == nil {
					_ = send(Frame{Type: Error, ID: task.ID, Error: err.Error()})
				}
				_ = send(Frame{Type: Finish, ID: task.ID, ExitCode: code})
				stop()
				cancel = nil
			}(f, taskCtx)
		case Cancel:
			if cancel != nil {
				cancel()
			}
		default:
			_ = send(Frame{Type: Error, ID: f.ID, Error: fmt.Sprintf("unsupported frame type %q", f.Type)})
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return nil
}

func runTask(ctx context.Context, f Frame, emit func(string, string) error) (int, error) {
	if len(f.Command) == 0 {
		return -1, fmt.Errorf("empty command")
	}
	cmd := exec.CommandContext(ctx, f.Command[0], f.Command[1:]...)
	cmd.Dir = f.Dir
	cmd.Env = append([]string(nil), f.Env...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return -1, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return -1, err
	}
	if err := cmd.Start(); err != nil {
		return -1, err
	}
	var wg sync.WaitGroup
	copyStream := func(name string, r io.Reader) {
		defer wg.Done()
		s := bufio.NewScanner(r)
		for s.Scan() {
			_ = emit(name, s.Text())
		}
	}
	wg.Add(2)
	go copyStream("stdout", stdout)
	go copyStream("stderr", stderr)
	wg.Wait()
	err = cmd.Wait()
	if err == nil {
		return 0, nil
	}
	if ctx.Err() != nil {
		return -1, ctx.Err()
	}
	if exitErr, ok := err.(*exec.ExitError); ok {
		return exitErr.ExitCode(), nil
	}
	return -1, err
}
