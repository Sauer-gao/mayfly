//! AWS Signature Version 4, checked: whether a request was signed by who has the secret key.
//! <https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html>

use axum::http::{HeaderMap, Method, Uri};
use hmac::{Hmac, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use sha2::{Digest, Sha256};
use time::macros::format_description;
use time::{OffsetDateTime, PrimitiveDateTime};

/// All but the characters SigV4 leaves as they are.
const ENCODED: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');
const PATH: &AsciiSet = &ENCODED.remove(b'/');

/// How far a request's clock may be from this one's, as AWS has it.
const MOST_SKEW: time::Duration = time::Duration::minutes(5);

#[derive(Clone)]
pub struct Keys {
    pub access: String,
    pub secret: String,
}

fn mac(key: &[u8], message: &str) -> Hmac<Sha256> {
    // HMAC takes a key of any length.
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap_or_else(|_| unreachable!());
    mac.update(message.as_bytes());
    mac
}

fn hmac(key: &[u8], message: &str) -> Vec<u8> {
    mac(key, message).finalize().into_bytes().to_vec()
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    (text.len().is_multiple_of(2) && text.is_ascii()).then_some(())?;
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).ok()).collect()
}

/// Says why a request is refused, or nothing when it is signed as it should be.
pub fn check(
    keys: &Keys,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    now: OffsetDateTime,
) -> Result<(), &'static str> {
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let authorization = header("authorization").ok_or("Missing Authentication Token")?;
    let parts = authorization.strip_prefix("AWS4-HMAC-SHA256").ok_or("Unsupported algorithm")?;
    let part = |name: &str| {
        parts.split(',').find_map(|part| part.trim().strip_prefix(name)?.strip_prefix('='))
    };
    let credential = part("Credential").ok_or("Authorization lacks its Credential")?;
    let signed = part("SignedHeaders").ok_or("Authorization lacks its SignedHeaders")?;
    let signature = part("Signature").ok_or("Authorization lacks its Signature")?;
    let (access, scope) = credential.split_once('/').ok_or("Credential has no scope")?;
    if access != keys.access {
        return Err("The security token included in the request is invalid.");
    }
    let mut scopes = scope.split('/');
    let (Some(date), Some(region), Some(service), Some("aws4_request"), None) =
        (scopes.next(), scopes.next(), scopes.next(), scopes.next(), scopes.next())
    else {
        return Err("Credential's scope is not date/region/service/aws4_request");
    };
    let at = header("x-amz-date").ok_or("The request lacks x-amz-date")?;
    let format = format_description!("[year][month][day]T[hour][minute][second]Z");
    let sent = PrimitiveDateTime::parse(at, format).map_err(|_| "x-amz-date is no date")?;
    if (now - sent.assume_utc()).abs() > MOST_SKEW || !at.starts_with(date) {
        return Err("Signature expired or not yet current");
    }
    let names: Vec<_> = signed.split(';').collect();
    if !names.contains(&"host") {
        return Err("The host header is not signed");
    }
    let mut canonical = format!("{method}\n{}\n{}\n", path(uri), query(uri));
    for name in &names {
        let values = headers.get_all(*name).iter().map(|value| value.to_str().unwrap_or_default());
        let words = |value: &str| value.split_whitespace().collect::<Vec<_>>().join(" ");
        let values: Vec<_> = values.map(words).collect();
        canonical += &format!("{name}:{}\n", values.join(","));
    }
    canonical += &format!("\n{signed}\n{}", hex(&Sha256::digest(body)));
    let hashed = hex(&Sha256::digest(canonical));
    let message = format!("AWS4-HMAC-SHA256\n{at}\n{scope}\n{hashed}");
    let key = hmac(format!("AWS4{}", keys.secret).as_bytes(), date);
    let key = hmac(&hmac(&hmac(&key, region), service), "aws4_request");
    let given = unhex(signature).ok_or("The signature is not hexadecimal")?;
    mac(&key, &message).verify_slice(&given).map_err(
        |_| "The request signature we calculated does not match the signature you provided.",
    )
}

/// The path as it was sent, encoded once more, as every service but S3 has it.
fn path(uri: &Uri) -> String {
    match uri.path() {
        "" => "/".to_owned(),
        path => utf8_percent_encode(path, PATH).to_string(),
    }
}

fn query(uri: &Uri) -> String {
    let encoded = |text: &str| {
        let plain: Vec<u8> = percent_decode_str(text).collect();
        percent_encoding::percent_encode(&plain, ENCODED).to_string()
    };
    let pairs = uri.query().unwrap_or_default().split('&').filter(|pair| !pair.is_empty());
    let mut pairs: Vec<_> = pairs
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .map(|(name, value)| (encoded(name), encoded(value)))
        .collect();
    pairs.sort();
    pairs.iter().map(|(name, value)| format!("{name}={value}")).collect::<Vec<_>>().join("&")
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    // AWS's own test suite for Signature Version 4, get-vanilla, get-vanilla-query-order-key-case and post-vanilla.
    const KEYS: (&str, &str) = ("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY");

    fn try_it(
        method: Method,
        uri: &str,
        signature: &str,
        now: OffsetDateTime,
    ) -> Result<(), &'static str> {
        let keys = Keys { access: KEYS.0.into(), secret: KEYS.1.into() };
        let mut headers = HeaderMap::new();
        headers.insert("host", "example.amazonaws.com".parse().unwrap());
        headers.insert("x-amz-date", "20150830T123600Z".parse().unwrap());
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, Signature={signature}"
        );
        headers.insert("authorization", authorization.parse().unwrap());
        check(&keys, &method, &uri.parse().unwrap(), &headers, b"", now)
    }

    const THEN: OffsetDateTime = datetime!(2015-08-30 12:36:30 UTC);

    #[test]
    fn takes_what_aws_signed() {
        let vanilla = "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31";
        assert_eq!(try_it(Method::GET, "/", vanilla, THEN), Ok(()));
        let ordered = "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500";
        assert_eq!(try_it(Method::GET, "/?Param2=value2&Param1=value1", ordered, THEN), Ok(()));
        let post = "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b";
        assert_eq!(try_it(Method::POST, "/", post, THEN), Ok(()));
    }

    #[test]
    fn refuses_another_request_and_another_time() {
        let vanilla = "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31";
        assert!(try_it(Method::GET, "/other", vanilla, THEN).is_err());
        assert!(try_it(Method::GET, "/", &vanilla.replace('5', "6"), THEN).is_err());
        assert!(try_it(Method::GET, "/", vanilla, THEN + time::Duration::minutes(6)).is_err());
    }
}
