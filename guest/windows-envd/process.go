package main

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"sync"
	"time"
	"unicode/utf16"

	processpb "agentenv/guest/windows-envd/internal/proto/process"
	"agentenv/guest/windows-envd/internal/proto/process/processconnect"
	"connectrpc.com/connect"
)

const (
	outputHistoryBytes  = 1 << 20
	outputHistoryEvents = 2048
	completedProcesses  = 32
)

type processService struct {
	processconnect.UnimplementedProcessHandler
	agent *agent
}

type process struct {
	cmd    *exec.Cmd
	info   *processpb.ProcessInfo
	stdin  io.WriteCloser
	input  sync.Mutex
	mu     sync.Mutex
	output []outputEvent
	base   uint64
	size   int
	ended  time.Time
	change chan struct{}
}

type outputEvent struct {
	event *processpb.ProcessEvent
	size  int
}

type processWriter struct {
	child  *process
	stderr bool
}

func (w processWriter) Write(data []byte) (int, error) {
	out := &processpb.ProcessEvent_DataEvent{}
	if w.stderr {
		out.Output = &processpb.ProcessEvent_DataEvent_Stderr{Stderr: slices.Clone(data)}
	} else {
		out.Output = &processpb.ProcessEvent_DataEvent_Stdout{Stdout: slices.Clone(data)}
	}
	w.child.append(&processpb.ProcessEvent{Event: &processpb.ProcessEvent_Data{Data: out}}, len(data), false)
	return len(data), nil
}

func (p *process) append(event *processpb.ProcessEvent, size int, ended bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.output = append(p.output, outputEvent{event: event, size: size})
	p.size += size
	for p.size > outputHistoryBytes || len(p.output) > outputHistoryEvents {
		p.size -= p.output[0].size
		p.output[0] = outputEvent{}
		p.output = p.output[1:]
		p.base++
	}
	if ended {
		p.ended = time.Now()
	}
	close(p.change)
	p.change = make(chan struct{})
}

func (p *process) stream(ctx context.Context, send func(*processpb.ProcessEvent) error) error {
	start := &processpb.ProcessEvent{Event: &processpb.ProcessEvent_Start{Start: &processpb.ProcessEvent_StartEvent{Pid: p.info.Pid}}}
	if err := send(start); err != nil {
		return err
	}
	var next uint64
	timer := time.NewTicker(15 * time.Second)
	defer timer.Stop()
	for {
		p.mu.Lock()
		next = max(next, p.base)
		if next < p.base+uint64(len(p.output)) {
			event := p.output[next-p.base].event
			p.mu.Unlock()
			if err := send(event); err != nil {
				return err
			}
			next++
			if event.GetEnd() != nil {
				return nil
			}
			continue
		}
		change := p.change
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-change:
		case <-timer.C:
			ping := &processpb.ProcessEvent{Event: &processpb.ProcessEvent_Keepalive{Keepalive: &processpb.ProcessEvent_KeepAlive{}}}
			if err := send(ping); err != nil {
				return err
			}
		}
	}
}

func (p *process) endedAt() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ended
}

func (p *process) wait() {
	err := p.cmd.Wait()
	end := &processpb.ProcessEvent_EndEvent{ExitCode: -1}
	if p.cmd.ProcessState != nil {
		end.ExitCode = int32(p.cmd.ProcessState.ExitCode())
		end.Exited = true
		end.Status = p.cmd.ProcessState.String()
	}
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) && !errors.Is(err, exec.ErrWaitDelay) {
		message := err.Error()
		end.Error = &message
	}
	p.append(&processpb.ProcessEvent{Event: &processpb.ProcessEvent_End{End: end}}, 0, true)
}

func (s *processService) List(context.Context, *connect.Request[processpb.ListRequest]) (*connect.Response[processpb.ListResponse], error) {
	s.agent.mu.RLock()
	defer s.agent.mu.RUnlock()
	result := &processpb.ListResponse{}
	for _, child := range s.agent.processes {
		if child.endedAt().IsZero() {
			result.Processes = append(result.Processes, child.info)
		}
	}
	return connect.NewResponse(result), nil
}

func (s *processService) Start(ctx context.Context, request *connect.Request[processpb.StartRequest], stream *connect.ServerStream[processpb.StartResponse]) error {
	child, err := s.agent.startProcess(request.Msg)
	if err != nil {
		return err
	}
	return child.stream(ctx, func(event *processpb.ProcessEvent) error { return stream.Send(&processpb.StartResponse{Event: event}) })
}

func (a *agent) startProcess(request *processpb.StartRequest) (*process, error) {
	if request.Pty != nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("PTY requires Windows console support"))
	}
	if request.Process == nil || request.Process.Cmd == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("process command is required"))
	}
	name, args := guestCommand(request.Process.Cmd, request.Process.Args)
	command := exec.Command(name, args...)
	command.Dir = a.localPath(request.Process.GetCwd())
	cfg := a.configuration()
	command.Env = os.Environ()
	for name, value := range cfg.EnvVars {
		command.Env = append(command.Env, name+"="+value)
	}
	for name, value := range request.Process.Envs {
		command.Env = append(command.Env, name+"="+value)
	}
	command.Env = append(command.Env, "AENV_SANDBOX_ID="+cfg.SandboxID)
	command.WaitDelay = 3 * time.Second
	child := &process{cmd: command, change: make(chan struct{})}
	child.info = &processpb.ProcessInfo{Config: request.Process, Tag: request.Tag}
	command.Stdout = processWriter{child: child}
	command.Stderr = processWriter{child: child, stderr: true}
	a.mu.Lock()
	defer a.mu.Unlock()
	if tag := request.GetTag(); tag != "" {
		for pid, other := range a.processes {
			if other.info.GetTag() == tag {
				if other.endedAt().IsZero() {
					return nil, connect.NewError(connect.CodeAlreadyExists, errors.New("process tag is in use"))
				}
				delete(a.processes, pid)
			}
		}
	}
	if request.Stdin == nil || request.GetStdin() {
		var err error
		child.stdin, err = command.StdinPipe()
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	if err := command.Start(); err != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, err)
	}
	child.info.Pid = uint32(command.Process.Pid)
	a.processes[child.info.Pid] = child
	go func() {
		child.wait()
		a.mu.Lock()
		defer a.mu.Unlock()
		a.pruneCompleted()
	}()
	return child, nil
}

func (a *agent) pruneCompleted() {
	var done []uint32
	for pid, child := range a.processes {
		if !child.endedAt().IsZero() {
			done = append(done, pid)
		}
	}
	if len(done) <= completedProcesses {
		return
	}
	slices.SortFunc(done, func(aPID, bPID uint32) int { return a.processes[aPID].endedAt().Compare(a.processes[bPID].endedAt()) })
	for _, pid := range done[:len(done)-completedProcesses] {
		delete(a.processes, pid)
	}
}

func guestCommand(name string, args []string) (string, []string) {
	if runtime.GOOS != "windows" {
		return name, args
	}
	var script string
	switch {
	case name == "/bin/bash" && len(args) == 3 && args[0] == "-l" && args[1] == "-c":
		script = args[2]
	case name == "/bin/sh" && len(args) == 2 && args[0] == "-c":
		script = args[1]
	default:
		return name, args
	}
	// The SDK sends POSIX login-shell wrappers. Use a native PowerShell shell
	// and retain the command's quoting when passing it through CreateProcess.
	prefix := "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false); $ProgressPreference = 'SilentlyContinue'; "
	return "powershell.exe", powerShellArgs(prefix + script)
}

func powerShellArgs(script string) []string {
	encoded := utf16.Encode([]rune(script))
	data := make([]byte, len(encoded)*2)
	for i, unit := range encoded {
		binary.LittleEndian.PutUint16(data[2*i:], unit)
	}
	return []string{"-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand", base64.StdEncoding.EncodeToString(data)}
}

func (a *agent) child(selector *processpb.ProcessSelector) (*process, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	switch selector.GetSelector().(type) {
	case *processpb.ProcessSelector_Pid:
		if child := a.processes[selector.GetPid()]; child != nil {
			return child, nil
		}
	case *processpb.ProcessSelector_Tag:
		for _, child := range a.processes {
			if child.info.Tag != nil && child.info.GetTag() == selector.GetTag() {
				return child, nil
			}
		}
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("process selector is required"))
	}
	return nil, connect.NewError(connect.CodeNotFound, errors.New("process not found"))
}

func (s *processService) Connect(ctx context.Context, request *connect.Request[processpb.ConnectRequest], stream *connect.ServerStream[processpb.ConnectResponse]) error {
	child, err := s.agent.child(request.Msg.Process)
	if err != nil {
		return err
	}
	return child.stream(ctx, func(event *processpb.ProcessEvent) error {
		return stream.Send(&processpb.ConnectResponse{Event: event})
	})
}

func (p *process) writeInput(input *processpb.ProcessInput) error {
	if _, ok := input.GetInput().(*processpb.ProcessInput_Stdin); !ok {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("stdin input is required"))
	}
	p.input.Lock()
	defer p.input.Unlock()
	if p.stdin == nil {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("process stdin is closed"))
	}
	if _, err := p.stdin.Write(input.GetStdin()); err != nil {
		return connect.NewError(connect.CodeFailedPrecondition, err)
	}
	return nil
}

func (s *processService) SendInput(_ context.Context, request *connect.Request[processpb.SendInputRequest]) (*connect.Response[processpb.SendInputResponse], error) {
	child, err := s.agent.child(request.Msg.Process)
	if err != nil {
		return nil, err
	}
	if err := child.writeInput(request.Msg.Input); err != nil {
		return nil, err
	}
	return connect.NewResponse(&processpb.SendInputResponse{}), nil
}

func (s *processService) StreamInput(_ context.Context, stream *connect.ClientStream[processpb.StreamInputRequest]) (*connect.Response[processpb.StreamInputResponse], error) {
	var child *process
	for stream.Receive() {
		switch event := stream.Msg().Event.(type) {
		case *processpb.StreamInputRequest_Start:
			if child != nil {
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("input stream already started"))
			}
			var err error
			child, err = s.agent.child(event.Start.Process)
			if err != nil {
				return nil, err
			}
		case *processpb.StreamInputRequest_Data:
			if child == nil {
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("input stream requires a start event"))
			}
			if err := child.writeInput(event.Data.Input); err != nil {
				return nil, err
			}
		}
	}
	if err := stream.Err(); err != nil {
		return nil, err
	}
	return connect.NewResponse(&processpb.StreamInputResponse{}), nil
}

func (s *processService) CloseStdin(_ context.Context, request *connect.Request[processpb.CloseStdinRequest]) (*connect.Response[processpb.CloseStdinResponse], error) {
	child, err := s.agent.child(request.Msg.Process)
	if err != nil {
		return nil, err
	}
	child.input.Lock()
	defer child.input.Unlock()
	if child.stdin != nil {
		_ = child.stdin.Close()
		child.stdin = nil
	}
	return connect.NewResponse(&processpb.CloseStdinResponse{}), nil
}

func (s *processService) SendSignal(_ context.Context, request *connect.Request[processpb.SendSignalRequest]) (*connect.Response[processpb.SendSignalResponse], error) {
	child, err := s.agent.child(request.Msg.Process)
	if err != nil {
		return nil, err
	}
	switch request.Msg.Signal {
	case processpb.Signal_SIGNAL_SIGTERM, processpb.Signal_SIGNAL_SIGKILL:
		if err := child.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		}
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("unsupported signal %s", request.Msg.Signal))
	}
	return connect.NewResponse(&processpb.SendSignalResponse{}), nil
}
