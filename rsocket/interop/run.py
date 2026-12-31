#!/usr/bin/env python3
"""Run every RSocket client against every server: this crate, rsocket-java, and
rsocket-go, and the TypeScript client, which has no server.

Usage: rsocket/interop/run.py [--all] [CLIENT-SERVER...]

Every client runs every case below and must report what EXPECTED says, unless
DIVERGENCES excuses the pair's case or it passes when run again, which only pairs
with rsocket-go may do. rsocket-java decides what is expected; the pairs without
this crate check that the cases themselves are fair, and --all also prints the
outcomes that were as expected. Java comes from the jars locked in java/jars.txt,
fetched into .local/rsocket-java; Go from go/go.sum.
"""
import hashlib
import json
import os
import subprocess
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
LOCAL = ROOT / ".local"
MAVEN = "https://repo1.maven.org/maven2/"
# Small enough to fragment the numbered payloads.
MTU = "64"

EXPECTED = {
    # Request-response: a payload without metadata, one of 5000 bytes with 300 of
    # metadata, 500 at once, one answered with no payload, and one that fails.
    "echo": "same",
    "echo-large": "same",
    "echo-many": "500 same",
    "response-empty": "empty",
    "response-error": "error 0x301 as asked",
    # Streams, granted 3 payloads at a time: 50 of them (this crate's client drops
    # its handle meanwhile, which must not end the stream), a failure after 2, and
    # one canceled after 5, which the responder must notice.
    "stream": "50 payloads 5000 bytes complete",
    "stream-error": "2 payloads 200 bytes error 0x301 as asked",
    "stream-cancel": "forgotten 0 pushed 0 canceled 1",
    # Channels: the request and 30 more echoed, the request alone, a failure, a
    # responder that takes 2 payloads and then sends 5, and a requester that
    # cancels after 3, whose connection must still work.
    "channel": "31 payloads 3004 bytes complete",
    "channel-request-only": "1 payloads 4 bytes complete",
    "channel-error": "0 payloads 0 bytes error 0x301 as asked",
    "channel-halt": "5 payloads 500 bytes complete",
    "channel-cancel": "same",
    # Three fire-and-forgets and two metadata pushes, as the responder counts them.
    "one-way": "forgotten 3 pushed 2 canceled 0",
    # The server asks the client before it answers.
    "callback": "called back",
}
# Defects of rsocket-go's client, which its own server or rsocket-java's provokes
# too. Some are races, so these cases may also pass.
EARLY = "sends one payload before the responder grants any"
PANIC = "panics when the responder of a channel cancels"
EMPTY = "reports a response without a payload as an empty payload"
DIVERGENCES = {
    "go-rust": {"response-empty": EMPTY, "channel": EARLY, "channel-error": PANIC, "channel-halt": f"{EARLY}, or {PANIC}"},
    "go-java": {"response-empty": EMPTY, "channel-error": PANIC, "channel-halt": PANIC},
    "go-go": {"response-empty": EMPTY, "channel-halt": PANIC,
              "channel-cancel": "fails the request after a canceled channel, for reasons not examined"},
}
# rsocket-go's server at times stops sending a stream that still has credit, and its
# client at times fails what follows a canceled channel, so a case may need this many runs.
GO_RUNS = 4


def jars():
    directory = LOCAL / "rsocket-java"
    directory.mkdir(parents=True, exist_ok=True)

    def fetch(line):
        digest, path = line.split()
        jar = directory / path.rsplit("/", 1)[1]
        if not jar.exists() or hashlib.sha256(jar.read_bytes()).hexdigest() != digest:
            with urllib.request.urlopen(MAVEN + path, timeout=60) as response:
                data = response.read()
            if hashlib.sha256(data).hexdigest() != digest:
                raise RuntimeError(f"{path} does not match its digest in jars.txt")
            jar.write_bytes(data)
        return str(jar)

    with ThreadPoolExecutor(8) as pool:
        return ":".join(pool.map(fetch, (HERE / "java/jars.txt").read_text().splitlines()))


def build_java():
    path, classes = jars(), LOCAL / "rsocket-java/classes"
    subprocess.run(["java", "-m", "jdk.compiler/com.sun.tools.javac.Main", "-proc:none",
                    "-cp", path, "-d", str(classes), str(HERE / "java/Peer.java")], check=True)
    return ["java", "-cp", f"{classes}:{path}", "Peer"]


def build_go():
    peer = LOCAL / "bin/rsocket-go-peer"
    subprocess.run(["go", "build", "-o", str(peer), "."], cwd=HERE / "go", check=True)
    return [str(peer)]


def build_rust():
    out = subprocess.run(["cargo", "build", "--locked", "--quiet", "-p", "basinsync-rsocket", "--example", "peer",
                          "--message-format", "json"], cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True).stdout
    found = [json.loads(line).get("executable") for line in out.splitlines()]
    return [next(path for path in found if path)]


def build_typescript():
    return ["bun", str(HERE / "typescript/peer.ts")]


def outcomes(client, url, names=tuple(EXPECTED)):
    """Each case's outcome. Cases run in two processes at once to save time."""

    def part(cases):
        found = {}
        while cases:
            done = subprocess.run([*client, "run", url, MTU, *cases], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  text=True, timeout=30 + 6 * len(cases))
            found.update(line.split(": ", 1) for line in done.stdout.splitlines() if ": " in line)
            cases = [case for case in cases if case not in found]
            if cases:
                # It crashed in this case; the others go on without it.
                why = (done.stderr.strip() or f"exit {done.returncode}").splitlines()[0]
                found[cases.pop(0)] = f"crashed: {why}"
        return found

    with ThreadPoolExecutor(2) as pool:
        parts = list(pool.map(part, [names[::2], names[1::2]]))
    return {**parts[0], **parts[1]}


def settled(pair, client, url):
    """Each case's outcome, after as many runs as the pair may take."""
    found = outcomes(client, url)
    for _ in range(GO_RUNS - 1 if "go" in pair.split("-") else 0):
        excused = DIVERGENCES.get(pair, {})
        again = [case for case in EXPECTED if found[case] != EXPECTED[case] and case not in excused]
        if again:
            found.update(outcomes(client, url, again))
    return found


def main(args):
    verbose = "--all" in args
    chosen = [arg for arg in args if arg != "--all"]
    with ThreadPoolExecutor() as pool:
        built = [pool.submit(build) for build in (build_rust, build_java, build_go, build_typescript)]
        peers = dict(zip(("rust", "java", "go", "typescript"), (b.result() for b in built)))
    pairs = [f"{client}-{server}" for client in peers for server in ("rust", "java", "go")]
    if unknown := set(chosen) - set(pairs):
        sys.exit(f"unknown pairs {sorted(unknown)}; choose from {pairs}")
    servers, failures = {}, 0
    try:
        for name in ("rust", "java", "go"):
            peer = peers[name]
            servers[name] = subprocess.Popen([*peer, "serve", MTU], stdout=subprocess.PIPE,
                                             stderr=subprocess.DEVNULL, text=True)
        urls = {name: server.stdout.readline().strip() for name, server in servers.items()}
        pairs = [pair for pair in pairs if not chosen or pair in chosen]
        with ThreadPoolExecutor(max(1, min(len(pairs), (os.cpu_count() or 2) // 2))) as pool:
            results = pool.map(lambda pair: settled(pair, peers[pair.split("-")[0]], urls[pair.split("-")[1]]), pairs)
            for pair, found in zip(pairs, results):
                wrong = 0
                for case, outcome in found.items():
                    if outcome == EXPECTED[case]:
                        if verbose:
                            print(f"ok {pair} {case}: {outcome}")
                    elif reason := DIVERGENCES.get(pair, {}).get(case):
                        print(f"known {pair} {case}: {pair.split('-')[0]} {reason}")
                    else:
                        wrong += 1
                        print(f"FAIL {pair} {case}: {outcome!r}, expected {EXPECTED[case]!r}")
                passed = sum(outcome == EXPECTED[case] for case, outcome in found.items())
                print(f"{pair}: {passed} of {len(found)} as expected", flush=True)
                failures += wrong
    finally:
        for server in servers.values():
            server.kill()
    return failures > 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
