// rsocket-go's side of the interop matrix; ../run.py says what each case does.
// `serve [MTU]` prints its URL and serves; `run URL MTU CASE...` prints a line
// for each case.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rsocket/rsocket-go"
	"github.com/rsocket/rsocket-go/payload"
	"github.com/rsocket/rsocket-go/rx"
	"github.com/rsocket/rsocket-go/rx/flux"
	"github.com/rsocket/rsocket-go/rx/mono"
)

type asked struct{}

func (asked) Error() string                { return "as asked" }
func (asked) ErrorCode() rsocket.ErrorCode { return 0x301 }
func (asked) ErrorData() []byte            { return []byte("as asked") }

func text(s string) payload.Payload { return payload.New([]byte(s), nil) }
func number(i int) payload.Payload  { return text(fmt.Sprintf("%0100d", i)) }

func app(peer rsocket.RSocket) rsocket.RSocket {
	var forgotten, pushed, canceled atomic.Int32
	return rsocket.NewAbstractSocket(
		rsocket.FireAndForget(func(payload.Payload) { forgotten.Add(1) }),
		rsocket.MetadataPush(func(payload.Payload) { pushed.Add(1) }),
		rsocket.RequestResponse(func(request payload.Payload) mono.Mono {
			switch request.DataUTF8() {
			case "empty":
				return mono.Empty()
			case "fail":
				return mono.Error(asked{})
			case "counts":
				return mono.Just(text(fmt.Sprintf("forgotten %d pushed %d canceled %d",
					forgotten.Load(), pushed.Load(), canceled.Load())))
			case "callback":
				return mono.Create(func(ctx context.Context, sink mono.Sink) {
					go func() {
						reply, err := peer.RequestResponse(text("called back")).Block(ctx)
						if err != nil {
							sink.Error(err)
						} else {
							sink.Success(payload.Clone(reply))
						}
					}()
				})
			}
			return mono.Just(payload.Clone(request))
		}),
		rsocket.RequestStream(func(request payload.Payload) flux.Flux {
			name := request.DataUTF8()
			if name == "forever" {
				// The sink buffers without limit, so it is paced.
				stop := make(chan struct{})
				var once sync.Once
				return flux.Create(func(_ context.Context, sink flux.Sink) {
					go func() {
						for i := 0; ; i++ {
							select {
							case <-stop:
								return
							case <-time.After(time.Millisecond):
								sink.Next(number(i))
							}
						}
					}()
				}).DoFinally(func(signal rx.SignalType) {
					if signal == rx.SignalCancel {
						canceled.Add(1)
					}
					once.Do(func() { close(stop) })
				})
			}
			count, err := strconv.Atoi(name)
			if name == "fail" {
				count, err = 2, asked{}
			}
			return flux.Create(func(_ context.Context, sink flux.Sink) {
				for i := 0; i < count; i++ {
					sink.Next(number(i))
				}
				if err != nil {
					sink.Error(err)
				} else {
					sink.Complete()
				}
			})
		}),
		rsocket.RequestChannel(func(request payload.Payload, requests flux.Flux) flux.Flux {
			first := payload.Clone(request)
			switch request.DataUTF8() {
			case "fail":
				return flux.Error(asked{})
			case "halt":
				return flux.Create(func(ctx context.Context, sink flux.Sink) {
					go func() {
						_, _ = requests.Take(1).BlockLast(ctx)
						for i := 0; i < 5; i++ {
							sink.Next(number(i))
						}
						sink.Complete()
					}()
				})
			}
			// Unlike rsocket-java, the library leaves the request out of requests.
			return flux.Create(func(ctx context.Context, sink flux.Sink) {
				sink.Next(first)
				// Subscribing waits for a frame to be sent, so not on this thread.
				go requests.Subscribe(ctx,
					rx.OnNext(func(p payload.Payload) error {
						sink.Next(payload.Clone(p))
						return nil
					}),
					// Completing waits until the peer has taken everything, and
					// this runs on the thread that hears from the peer.
					rx.OnComplete(func() { go sink.Complete() }),
					rx.OnError(sink.Error),
				)
			})
		}),
	)
}

func shown(err error) string {
	var failure rsocket.Error
	switch {
	case errors.As(err, &failure):
		return fmt.Sprintf("error 0x%x %s", uint32(failure.ErrorCode()), failure.ErrorData())
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	}
	return "broken: " + err.Error()
}

// receive counts payloads and adds up their data, granting 3 at a time, and
// cancels after limit of them.
func receive(ctx context.Context, payloads flux.Flux, limit int) string {
	count, size := 0, 0
	var subscription rx.Subscription
	end := make(chan string, 4)
	payloads.Subscribe(ctx,
		rx.OnSubscribe(func(_ context.Context, s rx.Subscription) {
			subscription = s
			s.Request(3)
		}),
		rx.OnNext(func(p payload.Payload) error {
			count++
			size += len(p.Data())
			if count == limit {
				subscription.Cancel()
				end <- "canceled"
			} else if count%3 == 0 {
				subscription.Request(3)
			}
			return nil
		}),
		rx.OnComplete(func() { end <- "complete" }),
		rx.OnError(func(err error) { end <- shown(err) }),
	)
	select {
	case how := <-end:
		return fmt.Sprintf("%d payloads %d bytes %s", count, size, how)
	case <-ctx.Done():
		return "timeout"
	}
}

func echo(ctx context.Context, socket rsocket.RSocket, data, metadata []byte) string {
	reply, err := socket.RequestResponse(payload.New(data, metadata)).Block(ctx)
	if err != nil {
		return shown(err)
	}
	got, present := reply.Metadata()
	if bytes.Equal(reply.Data(), data) && bytes.Equal(got, metadata) && present == (metadata != nil) {
		return "same"
	}
	return "different"
}

func response(ctx context.Context, socket rsocket.RSocket, request string) string {
	reply, err := socket.RequestResponse(text(request)).Block(ctx)
	switch {
	case err != nil:
		return shown(err)
	case reply == nil:
		return "empty"
	}
	return reply.DataUTF8()
}

// counts asks until it is as expected, since nothing says when these arrive.
func counts(ctx context.Context, socket rsocket.RSocket, expected string) string {
	for {
		reply := response(ctx, socket, "counts")
		if reply == expected || ctx.Err() != nil {
			return reply
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func channel(ctx context.Context, socket rsocket.RSocket, request string, count, limit int) string {
	return receive(ctx, socket.RequestChannel(text(request), flux.Create(func(_ context.Context, sink flux.Sink) {
		for i := 0; i < count; i++ {
			sink.Next(number(i))
		}
		sink.Complete()
	})), limit)
}

func run(ctx context.Context, name string, socket rsocket.RSocket) string {
	switch name {
	case "echo":
		return echo(ctx, socket, []byte("small"), nil)
	case "echo-large":
		return echo(ctx, socket, bytes.Repeat([]byte("d"), 5000), bytes.Repeat([]byte("m"), 300))
	case "echo-many":
		var same atomic.Int32
		var all sync.WaitGroup
		for i := 0; i < 500; i++ {
			all.Add(1)
			go func() {
				defer all.Done()
				if echo(ctx, socket, number(i).Data(), nil) == "same" {
					same.Add(1)
				}
			}()
		}
		all.Wait()
		return fmt.Sprintf("%d same", same.Load())
	case "response-empty":
		return response(ctx, socket, "empty")
	case "response-error":
		return response(ctx, socket, "fail")
	case "stream":
		return receive(ctx, socket.RequestStream(text("50")), 0)
	case "stream-error":
		return receive(ctx, socket.RequestStream(text("fail")), 0)
	case "stream-cancel":
		receive(ctx, socket.RequestStream(text("forever")), 5)
		return counts(ctx, socket, "forgotten 0 pushed 0 canceled 1")
	case "channel":
		return channel(ctx, socket, "echo", 30, 0)
	case "channel-request-only":
		return channel(ctx, socket, "echo", 0, 0)
	case "channel-error":
		return channel(ctx, socket, "fail", 0, 0)
	case "channel-halt":
		return channel(ctx, socket, "halt", 30, 0)
	case "channel-cancel":
		channel(ctx, socket, "echo", 1000, 3)
		return echo(ctx, socket, []byte("small"), nil)
	case "one-way":
		for i := 0; i < 3; i++ {
			socket.FireAndForget(text("forget"))
		}
		for i := 0; i < 2; i++ {
			socket.MetadataPush(payload.New(nil, []byte("m")))
		}
		return counts(ctx, socket, "forgotten 3 pushed 2 canceled 0")
	case "callback":
		return response(ctx, socket, "callback")
	}
	return "unknown case"
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func mtu(arg string) int {
	n, err := strconv.Atoi(arg)
	check(err)
	return n
}

func serve(args []string) {
	// The library cannot say which port it bound.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	addr := listener.Addr().String()
	check(listener.Close())
	server := rsocket.Receive().OnStart(func() { fmt.Printf("ws://%s/\n", addr) })
	if len(args) > 0 {
		server = server.Fragment(mtu(args[0]))
	}
	check(server.
		Acceptor(func(_ context.Context, _ payload.SetupPayload, peer rsocket.CloseableRSocket) (rsocket.RSocket, error) {
			return app(peer), nil
		}).
		Transport(rsocket.WebsocketServer().SetAddr(addr).SetPath("/").Build()).
		Serve(context.Background()))
}

func main() {
	if os.Args[1] == "serve" {
		serve(os.Args[2:])
		return
	}
	for _, name := range os.Args[4:] {
		// A case that breaks its connection must not fail the others.
		socket, err := rsocket.Connect().
			Fragment(mtu(os.Args[3])).
			Acceptor(func(context.Context, rsocket.RSocket) rsocket.RSocket { return app(nil) }).
			Transport(rsocket.WebsocketClient().SetURL(os.Args[2]).Build()).
			Start(context.Background())
		check(err)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		fmt.Printf("%s: %s\n", name, run(ctx, name, socket))
		cancel()
		_ = socket.Close()
	}
}
