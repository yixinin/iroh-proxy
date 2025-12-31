//! Demonstration of using h3-iroh as a server without framework.
//!
//! run using `cargo run --example server -- --root .`

use std::str::FromStr;

use anyhow::{Context, Result};
use bytes::{Buf, Bytes, BytesMut};
use h3::{quic::BidiStream, server::RequestStream};
use http::{Request, Uri, Version};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use iroh::{SecretKey, endpoint::Incoming};
use iroh_tickets::endpoint::EndpointTicket;
use tracing::{Instrument, Span, error, field, info, info_span};

pub async fn run_proxy() -> Result<()> {
    tracing_subscriber::fmt().init();
    let secret_key =
        SecretKey::from_str("1f8737dcda7138fa3abda4b4789ec7e5482e045b21894365377b892644696ae1")
            .unwrap_or_else(|_| {
                let s = SecretKey::generate(&mut rand::rng());
                println!("Generated a new endpoint secret. To reuse, set");
                println!(
                    "\tIROH_SECRET={}",
                    data_encoding::HEXLOWER.encode(&s.to_bytes())
                );
                s
            });

    let ep = iroh::Endpoint::builder()
        .alpns(vec![b"iroh+h3".to_vec()])
        .secret_key(secret_key)
        .bind()
        .await?;

    info!("accepting connections on endpoint: {}", ep.id());

    // Wait for direct addresses and a RelayUrl before printing a EndpointTicket.
    ep.online().await;
    let ticket = EndpointTicket::new(ep.addr());
    info!("endpoint ticket: {ticket}");

    // Handle incoming connections
    while let Some(incoming) = ep.accept().await {
        tokio::spawn({
            async move {
                if let Err(err) = handle_connection(incoming).await {
                    error!("failed connection: {err:#}");
                }
            }
            .instrument(info_span!("conn", remote_endpoint_id = field::Empty))
        });
    }
    ep.close().await;

    Ok(())
}

async fn handle_connection(incoming: Incoming) -> Result<()> {
    let conn = incoming.accept()?.await?;
    let remote_endpoint_id = conn.remote_id();
    let span = Span::current();
    span.record(
        "remote_endpoint_id",
        remote_endpoint_id.fmt_short().to_string(),
    );
    info!("new connection");

    let mut h3_conn = h3::server::Connection::new(crate::h3_iroh::Connection::new(conn)).await?;
    loop {
        match h3_conn.accept().await {
            Ok(Some(req_resolver)) => {
                let (req, stream) = match req_resolver.resolve_request().await {
                    Ok((req, stream)) => (req, stream),
                    Err(err) => {
                        error!("stream error: {err:#}");
                        continue;
                    }
                };
                info!(?req, "new request");
                tokio::spawn({
                    async move {
                        if let Err(err) = handle_request(req, stream).await {
                            error!("request failed: {err:#}");
                        }
                    }
                    .instrument(info_span!("req"))
                });
            }
            Ok(None) => {
                break;
            }
            Err(err) => {
                error!("connection error: {err:#}");
                break;
            }
        }
    }

    Ok(())
}

async fn handle_request<T>(req: Request<()>, mut stream: RequestStream<T, Bytes>) -> Result<()>
where
    T: BidiStream<Bytes>,
{
    const BACKEND: &str = "http://10.0.0.73:5212";
    // 创建hyper HTTP客户端
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    // 读取请求体
    let mut body_bytes = BytesMut::new();
    while let Some(chunk) = stream.recv_data().await? {
        body_bytes.extend_from_slice(chunk.chunk());
    }
    eprintln!(
        "incoming request, method: {:?} url: {:?}, body: {:?}",
        req.method(),
        req.uri(),
        body_bytes.len()
    );
    // 构建转发到后端的请求URI
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.to_string())
        .unwrap_or_else(|| "/".to_string());
    let backend_uri = format!("{}{}", BACKEND, path_and_query);
    let backend_uri = Uri::from_str(&backend_uri)?;
    // 构建转发到后端的请求
    let mut req_builder = Request::builder()
        .method(req.method())
        .uri(backend_uri)
        .version(Version::HTTP_11);
    for (name, value) in req.headers() {
        req_builder = req_builder.header(name, value);
    }

    let proxy_req = req_builder.body(Full::new(body_bytes.freeze()))?;
    // 发送请求到后端
    let proxy_resp = client.request(proxy_req).await?;
    let status = proxy_resp.status();
    // 构建响应
    let mut resp_builder = http::Response::builder()
        .status(status)
        .version(Version::HTTP_3);
    for (k, v) in proxy_resp.headers() {
        resp_builder = resp_builder.header(k, v);
    }

    let resp = resp_builder.body(())?;
    // 发送响应头
    stream.send_response(resp).await?;
    // 转发响应体
    let body = proxy_resp.into_body().collect().await?.to_bytes();
    eprintln!(
        "outgoing response, method: {:?}, uri: {:?}, status: {:?}, body: {:?}",
        req.method(),
        req.uri(),
        status,
        body.len()
    );
    if !body.is_empty() {
        stream.send_data(Bytes::from(body)).await?;
    }
    stream.finish().await?;
    Ok(())
}
