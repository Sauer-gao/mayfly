//! The least a Lambda function can be, to time everything that is not the function: it takes an event and answers
//! with how many it has had. It speaks to the Runtime API over one connection, opened before the point is taken and
//! used after the fork.

use std::io::{BufRead, BufReader, Read, Result, Write};
use std::net::TcpStream;

fn ask(api: &mut BufReader<TcpStream>, request: &str) -> Result<(String, Vec<u8>)> {
    api.get_mut().write_all(request.as_bytes())?;
    let (mut id, mut length) = (String::new(), 0);
    loop {
        let mut line = String::new();
        api.read_line(&mut line)?;
        let Some((name, value)) = line.trim().split_once(": ") else {
            if line.trim().is_empty() { break } else { continue }
        };
        match name.to_ascii_lowercase().as_str() {
            "lambda-runtime-aws-request-id" => id = value.to_owned(),
            "content-length" => length = value.parse().unwrap_or(0),
            _ => {}
        }
    }
    let mut body = vec![0; length];
    api.read_exact(&mut body)?;
    Ok((id, body))
}

fn main() -> Result<()> {
    let host = std::env::var("AWS_LAMBDA_RUNTIME_API").expect("this runs in Lambda, or on mayfly");
    let stream = TcpStream::connect(&host)?;
    stream.set_nodelay(true)?;
    let mut api = BufReader::new(stream);
    let base = "/2018-06-01/runtime/invocation";
    for served in 1.. {
        let (id, event) = ask(&mut api, &format!("GET {base}/next HTTP/1.1\r\nhost: {host}\r\n\r\n"))?;
        let answer = format!(r#"{{"served":{served},"event_bytes":{}}}"#, event.len());
        let length = answer.len();
        ask(&mut api, &format!("POST {base}/{id}/response HTTP/1.1\r\nhost: {host}\r\ncontent-length: {length}\r\n\r\n{answer}"))?;
    }
    Ok(())
}
