package tests

import (
	"context"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	ultimav1 "github.com/pschlump/ultima/gen/go/ultima/v1"
	"github.com/pschlump/ultima/lib/grpcsrv"
	"github.com/pschlump/ultima/lib/scripting"
	"github.com/pschlump/ultima/lib/wssession"
	"github.com/pschlump/ultima/lib/wssrv"
)

const networkFunctionLibrary = `#!lua name=network
redis.register_function('answer', function() return 42 end)
redis.register_function('writer', function(keys, args)
	return redis.call('SET', keys[1], args[1])
end)
redis.register_function{
	function_name='reader', callback=function(keys, args)
		return redis.call('GET', keys[1])
	end, flags={'no-writes'}
}
redis.register_function('loop', function() while true do end end)
redis.register_function('writeLoop', function(keys, args)
	redis.call('SET', keys[1], args[1])
	while true do end
end)
`

func TestM10FunctionRESP(t *testing.T) {
	addr, _ := m8RESP(t, scripting.Config{})
	c := m3Dial(t, addr)
	if got := c.do(t, "FUNCTION", "LOAD", networkFunctionLibrary); got != "+network" {
		t.Fatalf("FUNCTION LOAD = %q", got)
	}
	if got := c.do(t, "FCALL", "answer", "0"); got != ":42" {
		t.Fatalf("FCALL answer = %q", got)
	}
	if got := c.do(t, "FCALL", "writer", "1", "fk", "fv"); got != "+OK" {
		t.Fatalf("FCALL writer = %q", got)
	}
	if got := c.do(t, "FCALL_RO", "reader", "1", "fk"); got != "fv" {
		t.Fatalf("FCALL_RO reader = %q", got)
	}
}

func TestM10FunctionGRPC(t *testing.T) {
	eng := m8Engine(t, scripting.Config{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpcsrv.New(eng, nil, 0)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.GracefulStop)
	t.Cleanup(func() { _ = lis.Close() })
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := ultimav1.NewUltimaClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	exec := func(command string, args ...string) *ultimav1.Value {
		t.Helper()
		argv := [][]byte{[]byte("load"), []byte(networkFunctionLibrary)}
		if command != "FUNCTION" {
			argv = nil
			for _, arg := range args {
				argv = append(argv, []byte(arg))
			}
		}
		r, err := client.ExecGeneric(ctx, &ultimav1.CommandRequest{Command: command, Args: argv})
		if err != nil {
			t.Fatal(err)
		}
		return r.Reply
	}
	if got := exec("FUNCTION").GetSimpleString(); got != "network" {
		t.Fatalf("gRPC FUNCTION LOAD = %q", got)
	}
	if got := exec("FCALL", "answer", "0").GetInt(); got != 42 {
		t.Fatalf("gRPC FCALL = %d", got)
	}
	if got := exec("FCALL", "writer", "1", "gk", "gv").GetSimpleString(); got != "OK" {
		t.Fatalf("gRPC writer = %q", got)
	}
	if got := string(exec("FCALL_RO", "reader", "1", "gk").GetBlobString()); got != "gv" {
		t.Fatalf("gRPC reader = %q", got)
	}
}

func TestM10FunctionWS(t *testing.T) {
	eng := m8Engine(t, scripting.Config{})
	reg := wssession.NewRegistry(eng, 0, 0, testLogger())
	t.Cleanup(reg.Close)
	router := chi.NewRouter()
	router.Get("/ws/v1", wssrv.Handler(eng, nil, reg, testLogger(), nil, 0))
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)
	conn := wsDial(t, "ws"+strings.TrimPrefix(srv.URL, "http")+"/ws/v1")

	replies := wsRoundTrip(t, conn,
		wsGeneric("function", "load", networkFunctionLibrary),
		wsGeneric("fcall", "answer", "0"),
		wsGeneric("fcall", "writer", "1", "wk", "wv"),
		wsGeneric("fcall_ro", "reader", "1", "wk"),
	)
	if got := replies[0].Reply.GetSimpleString(); got != "network" {
		t.Fatalf("WS FUNCTION LOAD = %q", got)
	}
	if got := replies[1].Reply.GetInt(); got != 42 {
		t.Fatalf("WS FCALL = %d", got)
	}
	if got := replies[2].Reply.GetSimpleString(); got != "OK" {
		t.Fatalf("WS writer = %q", got)
	}
	if got := string(replies[3].Reply.GetBlobString()); got != "wv" {
		t.Fatalf("WS reader = %q", got)
	}
}

func TestM10FunctionKill(t *testing.T) {
	addr, _ := m8RESP(t, scripting.Config{LuaTimeLimitMs: 100, HardDeadlineMs: 10000})
	c1 := m3Dial(t, addr)
	c2 := m3Dial(t, addr)
	if got := c1.do(t, "FUNCTION", "LOAD", networkFunctionLibrary); got != "+network" {
		t.Fatal(got)
	}
	c1.send(t, "FCALL", "loop", "0")
	m8WaitBusy(t, c2)
	c2.send(t, "FUNCTION", "KILL")
	if got := c2.recv(t); got != "+OK" {
		t.Fatalf("FUNCTION KILL = %q", got)
	}
	if got := c1.recv(t); !strings.Contains(got, "Script killed by user") {
		t.Fatalf("killed FCALL = %q", got)
	}
	if got := c2.do(t, "PING"); got != "+PONG" {
		t.Fatalf("PING after kill = %q", got)
	}
}

func TestM10FunctionUnkillableAfterWrite(t *testing.T) {
	addr, _ := m8RESP(t, scripting.Config{LuaTimeLimitMs: 100, HardDeadlineMs: 400})
	c1 := m3Dial(t, addr)
	c2 := m3Dial(t, addr)
	if got := c1.do(t, "FUNCTION", "LOAD", networkFunctionLibrary); got != "+network" {
		t.Fatal(got)
	}
	c1.send(t, "FCALL", "writeLoop", "1", "function:write", "kept")
	m8WaitBusy(t, c2)
	c2.send(t, "FUNCTION", "KILL")
	if got := c2.recv(t); !strings.HasPrefix(got, "-UNKILLABLE") {
		t.Fatalf("FUNCTION KILL after write = %q", got)
	}
	if got := c1.recv(t); !strings.Contains(got, "hard execution deadline") {
		t.Fatalf("watchdog reply = %q", got)
	}
	if got := c2.do(t, "GET", "function:write"); got != "kept" {
		t.Fatalf("partial function write = %q", got)
	}
}
