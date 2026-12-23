// rsocket-java's side of the interop matrix; ../run.py says what each case does.
// `serve [MTU]` prints its URL and serves; `run URL MTU CASE...` prints a line
// for each case.
import io.rsocket.ConnectionSetupPayload;
import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.SocketAcceptor;
import io.rsocket.core.RSocketConnector;
import io.rsocket.core.RSocketServer;
import io.rsocket.exceptions.CustomRSocketException;
import io.rsocket.RSocketErrorException;
import io.rsocket.transport.netty.client.WebsocketClientTransport;
import io.rsocket.transport.netty.server.CloseableChannel;
import io.rsocket.transport.netty.server.WebsocketServerTransport;
import io.rsocket.util.DefaultPayload;
import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class Peer {
  static Payload number(long i) {
    return DefaultPayload.create(String.format("%0100d", i));
  }

  static RuntimeException failure() {
    return new CustomRSocketException(0x301, "as asked");
  }

  static class App implements RSocket {
    final AtomicInteger forgotten = new AtomicInteger();
    final AtomicInteger pushed = new AtomicInteger();
    final AtomicInteger canceled = new AtomicInteger();
    final RSocket peer;

    App(RSocket peer) {
      this.peer = peer;
    }

    @Override
    public Mono<Void> fireAndForget(Payload request) {
      request.release();
      forgotten.incrementAndGet();
      return Mono.empty();
    }

    @Override
    public Mono<Void> metadataPush(Payload request) {
      request.release();
      pushed.incrementAndGet();
      return Mono.empty();
    }

    @Override
    public Mono<Payload> requestResponse(Payload request) {
      switch (request.getDataUtf8()) {
        case "empty":
          return Mono.empty();
        case "fail":
          return Mono.error(failure());
        case "counts":
          return Mono.just(
              DefaultPayload.create(
                  "forgotten " + forgotten + " pushed " + pushed + " canceled " + canceled));
        case "callback":
          return peer.requestResponse(DefaultPayload.create("called back"));
        default:
          return Mono.just(request);
      }
    }

    @Override
    public Flux<Payload> requestStream(Payload request) {
      Flux<Payload> numbers =
          Flux.<Payload, Long>generate(
              () -> 0L,
              (i, sink) -> {
                sink.next(number(i));
                return i + 1;
              });
      switch (request.getDataUtf8()) {
        case "forever":
          return numbers.doOnCancel(canceled::incrementAndGet);
        case "fail":
          return numbers.take(2).concatWith(Mono.error(failure()));
        default:
          return numbers.take(Long.parseLong(request.getDataUtf8()));
      }
    }

    @Override
    public Flux<Payload> requestChannel(Publisher<Payload> requests) {
      return Flux.from(requests)
          .switchOnFirst(
              (first, all) -> {
                String request = first.hasValue() ? first.get().getDataUtf8() : "";
                switch (request) {
                  case "fail":
                    return Flux.error(failure());
                  case "halt":
                    return all.take(2).thenMany(Flux.range(0, 5).map(Peer::number));
                  default:
                    return all.limitRate(4);
                }
              });
    }
  }

  static String shown(Throwable error) {
    if (error instanceof RSocketErrorException e) {
      return String.format("error 0x%x %s", e.errorCode(), e.getMessage());
    }
    return error.getCause() instanceof TimeoutException || error instanceof TimeoutException
        ? "timeout"
        : "broken: " + error;
  }

  static Mono<String> total(Flux<Payload> payloads) {
    AtomicInteger count = new AtomicInteger();
    AtomicInteger bytes = new AtomicInteger();
    return payloads
        .limitRate(3)
        .doOnNext(
            p -> {
              count.incrementAndGet();
              bytes.addAndGet(p.getData().remaining());
            })
        .then(Mono.just("complete"))
        .onErrorResume(e -> Mono.just(shown(e)))
        .map(end -> count + " payloads " + bytes + " bytes " + end);
  }

  static Mono<String> echo(RSocket socket, Payload request) {
    return socket
        .requestResponse(request)
        .map(
            reply ->
                reply.getData().equals(request.getData())
                        && reply.hasMetadata() == request.hasMetadata()
                        && reply.getMetadata().equals(request.getMetadata())
                    ? "same"
                    : "different");
  }

  static Mono<String> response(RSocket socket, String request) {
    return socket
        .requestResponse(DefaultPayload.create(request))
        .map(Payload::getDataUtf8)
        .defaultIfEmpty("empty");
  }

  // Asked until it is as expected, since nothing says when these arrive.
  static Mono<String> counts(RSocket socket, String expected) {
    return Mono.defer(() -> response(socket, "counts"))
        .filter(expected::equals)
        .repeatWhenEmpty(n -> n.delayElements(Duration.ofMillis(20)));
  }

  static Flux<Payload> channel(RSocket socket, String request, int count) {
    return socket.requestChannel(
        Flux.range(0, count).map(Peer::number).startWith(DefaultPayload.create(request)));
  }

  static Mono<String> run(String name, RSocket socket) {
    switch (name) {
      case "echo":
        return echo(socket, DefaultPayload.create("small"));
      case "echo-large":
        byte[] data = new byte[5000], metadata = new byte[300];
        Arrays.fill(data, (byte) 'd');
        Arrays.fill(metadata, (byte) 'm');
        return echo(socket, DefaultPayload.create(data, metadata));
      case "echo-many":
        return Flux.range(0, 500)
            .flatMap(i -> echo(socket, number(i)), 500)
            .filter("same"::equals)
            .count()
            .map(n -> n + " same");
      case "response-empty":
        return response(socket, "empty");
      case "response-error":
        return response(socket, "fail");
      case "stream":
        return total(socket.requestStream(DefaultPayload.create("50")));
      case "stream-error":
        return total(socket.requestStream(DefaultPayload.create("fail")));
      case "stream-cancel":
        return socket
            .requestStream(DefaultPayload.create("forever"))
            .limitRate(3)
            .take(5)
            .then(counts(socket, "forgotten 0 pushed 0 canceled 1"));
      case "channel":
        return total(channel(socket, "echo", 30));
      case "channel-request-only":
        return total(channel(socket, "echo", 0));
      case "channel-error":
        return total(channel(socket, "fail", 0));
      case "channel-halt":
        return total(channel(socket, "halt", 30));
      case "channel-cancel":
        return socket
            .requestChannel(
                Flux.interval(Duration.ofMillis(5))
                    .onBackpressureDrop()
                    .map(Peer::number)
                    .startWith(DefaultPayload.create("echo")))
            .limitRate(3)
            .take(3)
            .then(echo(socket, DefaultPayload.create("small")));
      case "one-way":
        return Mono.defer(() -> socket.fireAndForget(DefaultPayload.create("forget")))
            .repeat(2)
            .then(
                Mono.defer(() -> socket.metadataPush(DefaultPayload.create("", "m")))
                    .repeat(1)
                    .then())
            .then(counts(socket, "forgotten 3 pushed 2 canceled 0"));
      case "callback":
        return response(socket, "callback");
      default:
        return Mono.just("unknown case");
    }
  }

  public static void main(String[] args) {
    if (args[0].equals("serve")) {
      RSocketServer server =
          RSocketServer.create((ConnectionSetupPayload setup, RSocket peer) -> Mono.just(new App(peer)));
      if (args.length > 1) {
        server.fragment(Integer.parseInt(args[1]));
      }
      CloseableChannel channel = server.bindNow(WebsocketServerTransport.create("127.0.0.1", 0));
      System.out.println("ws://127.0.0.1:" + channel.address().getPort() + "/");
      channel.onClose().block();
      return;
    }
    for (String name : Arrays.asList(args).subList(3, args.length)) {
      // A case that breaks its connection must not fail the others.
      RSocket socket =
          RSocketConnector.create()
              .fragment(Integer.parseInt(args[2]))
              .acceptor(SocketAcceptor.with(new App(null)))
              .connect(WebsocketClientTransport.create(URI.create(args[1])))
              .block();
      String line;
      try {
        line = run(name, socket).timeout(Duration.ofSeconds(5)).block();
      } catch (RuntimeException e) {
        line = shown(e);
      }
      System.out.println(name + ": " + line);
      socket.dispose();
    }
    System.exit(0);
  }
}
