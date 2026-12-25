//! A registry of one image: the mayfly guest service. A worker pulls a guest service from a registry, so without this
//! an operator would need one before a first try. It serves what a pull asks for and takes no push.
//! <https://github.com/opencontainers/distribution-spec/blob/main/spec.md>

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use axum::Router;
use axum::extract::{self, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::sigv4::hex;

const MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const CONFIG: &str = "application/vnd.oci.image.config.v1+json";
const LAYER: &str = "application/vnd.oci.image.layer.v1.tar";

struct Blob {
    digest: String,
    bytes: Bytes,
}

impl Blob {
    fn new(bytes: Vec<u8>) -> Self {
        Self { digest: format!("sha256:{}", hex(&Sha256::digest(&bytes))), bytes: bytes.into() }
    }
}

pub struct Image {
    manifest: Blob,
    config: Blob,
    layer: Blob,
}

impl Image {
    /// The image whose one layer holds this program as `/bin/mayfly-runtime`.
    pub fn of(program: &[u8]) -> io::Result<Self> {
        let mut layer = tar::Builder::new(Vec::new());
        let mut entry = tar::Header::new_ustar();
        entry.set_mode(0o755);
        entry.set_size(program.len() as u64);
        layer.append_data(&mut entry, "bin/mayfly-runtime", program)?;
        let layer = Blob::new(layer.into_inner()?);
        // The program is built for the architecture it says: EM_AARCH64 is 183.
        let arm = program.get(18..20) == Some(&183u16.to_le_bytes());
        let config = json!({
            "architecture": if arm { "arm64" } else { "amd64" },
            "os": "linux",
            "config": { "Entrypoint": ["/bin/mayfly-runtime"] },
            "rootfs": { "type": "layers", "diff_ids": [layer.digest] },
        });
        let config = Blob::new(config.to_string().into_bytes());
        let part = |media: &str, blob: &Blob| {
            json!({ "mediaType": media, "digest": blob.digest, "size": blob.bytes.len() })
        };
        let manifest = json!({
            "schemaVersion": 2,
            "mediaType": MANIFEST,
            "config": part(CONFIG, &config),
            "layers": [part(LAYER, &layer)],
        });
        Ok(Self { manifest: Blob::new(manifest.to_string().into_bytes()), config, layer })
    }

    pub fn digest(&self) -> &str {
        &self.manifest.digest
    }
}

const REPOSITORY: &str = "mayfly/runtime";

fn router(image: Arc<Image>) -> Router {
    Router::new()
        .route("/v2/", get(async || axum::Json(json!({}))))
        .route("/v2/mayfly/runtime/manifests/{reference}", get(manifest))
        .route("/v2/mayfly/runtime/blobs/{digest}", get(blob))
        .with_state(image)
}

fn give(media: &'static str, blob: &Blob) -> Response {
    let headers = [
        (header::CONTENT_TYPE.as_str(), media.to_owned()),
        ("docker-content-digest", blob.digest.clone()),
    ];
    (headers, blob.bytes.clone()).into_response()
}

async fn manifest(
    State(image): State<Arc<Image>>,
    extract::Path(reference): extract::Path<String>,
) -> Response {
    // There is one image, whatever tag it is asked for by. A digest names exactly one.
    if reference.starts_with("sha256:") && reference != image.manifest.digest {
        return StatusCode::NOT_FOUND.into_response();
    }
    give(MANIFEST, &image.manifest)
}

async fn blob(
    State(image): State<Arc<Image>>,
    extract::Path(digest): extract::Path<String>,
) -> Response {
    let blobs = [&image.config, &image.layer];
    match blobs.into_iter().find(|blob| blob.digest == digest) {
        Some(blob) => give("application/octet-stream", blob),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

pub async fn serve(program: &Path, listen: SocketAddr) -> Result<(), Box<dyn std::error::Error>> {
    let read = std::fs::read(program);
    let read = read.map_err(|error| format!("{}: {error}", program.display()))?;
    let image = Arc::new(Image::of(&read)?);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let version = env!("CARGO_PKG_VERSION");
    println!("{listen}/{REPOSITORY}:{version}@{}", image.digest());
    axum::serve(listener, router(image)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    async fn get(image: &Arc<Image>, path: &str) -> (StatusCode, Bytes) {
        let request = Request::get(path).body(Body::empty()).unwrap();
        let answer = router(image.clone()).oneshot(request).await.unwrap();
        let status = answer.status();
        (status, answer.into_body().collect().await.unwrap().to_bytes())
    }

    #[tokio::test]
    async fn a_pull_finds_the_program() {
        let image = Arc::new(Image::of(b"a program").unwrap());
        let (status, manifest) = get(&image, "/v2/mayfly/runtime/manifests/0.1.0").await;
        assert_eq!(status, 200);
        let manifest: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
        let layer = manifest["layers"][0]["digest"].as_str().unwrap();
        let (status, layer) = get(&image, &format!("/v2/mayfly/runtime/blobs/{layer}")).await;
        assert_eq!(status, 200);
        assert_eq!(manifest["layers"][0]["size"], layer.len());
        let mut layer = tar::Archive::new(&layer[..]);
        let entry = layer.entries().unwrap().next().unwrap().unwrap();
        assert_eq!(entry.path().unwrap().to_str(), Some("bin/mayfly-runtime"));
        assert_eq!(entry.header().mode().unwrap(), 0o755);
        let none = format!("sha256:{}", "0".repeat(64));
        assert_eq!(get(&image, &format!("/v2/mayfly/runtime/blobs/{none}")).await.0, 404);
        assert_eq!(get(&image, &format!("/v2/mayfly/runtime/manifests/{none}")).await.0, 404);
    }
}
