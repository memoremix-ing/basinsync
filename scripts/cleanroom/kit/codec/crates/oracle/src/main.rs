//! `basinsync-oracle`: reads one JSON request per line on stdin and writes
//! exactly one JSON response per line on stdout (see ORACLE-INTERFACE.md).

use std::io::{self, BufRead, Write};

use basinsync_oracle::respond;
use serde_json::json;

fn main() {
    std::panic::set_hook(Box::new(|_| {}));
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    let mut reader = stdin.lock();
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
        if buf.last() == Some(&b'\n') {
            buf.pop();
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
        }
        let resp = match std::str::from_utf8(&buf) {
            Ok(line) => respond(line),
            Err(_) => json!({"error": "request line is not UTF-8"}),
        };
        if writeln!(out, "{resp}").and_then(|_| out.flush()).is_err() {
            break;
        }
    }
}

