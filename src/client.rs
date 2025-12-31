use std::{future, str::FromStr, sync::Arc};

use anyhow::Result;
use bytes::{Buf, Bytes, BytesMut};
use iroh::EndpointAddr;
use iroh_tickets::endpoint::EndpointTicket;

// 导入h3_iroh模块
use crate::h3_iroh;

/// H3Client结构体，封装h3客户端连接逻辑
pub struct H3Client {
    endpoint: iroh::Endpoint,
    drive_task: tokio::task::JoinHandle<Result<()>>,
    send_request: Arc<tokio::sync::Mutex<h3::client::SendRequest<h3_iroh::OpenStreams, Bytes>>>,
}

impl H3Client {
    /// 创建新的H3Client实例
    /// uri: iroh+h3://<endpoint_ticket>/<path>
    pub async fn new(ticket: &str) -> Result<Self> {
        let ticket = EndpointTicket::from_str(ticket)?;
        let addr: EndpointAddr = ticket.into();

        let ep = iroh::Endpoint::builder().bind().await?;

        let conn = ep.connect(addr, b"iroh+h3").await?;
        eprintln!("success connect to remote: {:?}", conn.remote_id());
        let conn = h3_iroh::Connection::new(conn);

        let (mut driver, send_request) = h3::client::new(conn).await?;
        let send_request = Arc::new(tokio::sync::Mutex::new(send_request));

        // 驱动h3连接的任务
        let drive_task = tokio::spawn(async move {
            let err = future::poll_fn(|cx| driver.poll_close(cx)).await;
            match err {
                h3::error::ConnectionError::Local { ref error, .. } => {
                    if matches!(error, h3::error::LocalError::Closing { .. }) {
                        Ok(())
                    } else {
                        Err(err.into())
                    }
                }
                _ => Err(err.into()),
            }
        });

        Ok(Self {
            endpoint: ep,
            drive_task,
            send_request,
        })
    }

    /// 发送GET请求
    pub async fn get(&self, uri: &http::Uri) -> Result<http::Response<Bytes>> {
        self.send_request_with_body(uri, http::Method::GET, None)
            .await
    }

    /// 发送POST请求
    pub async fn post(&self, uri: &http::Uri, body: Bytes) -> Result<http::Response<Bytes>> {
        self.send_request_with_body(uri, http::Method::POST, Some(body))
            .await
    }

    /// 发送PUT请求
    pub async fn put(&self, uri: &http::Uri, body: Bytes) -> Result<http::Response<Bytes>> {
        self.send_request_with_body(uri, http::Method::PUT, Some(body))
            .await
    }

    /// 发送DELETE请求
    pub async fn delete(&self, uri: &http::Uri) -> Result<http::Response<Bytes>> {
        self.send_request_with_body(uri, http::Method::DELETE, None)
            .await
    }

    /// 通用请求发送方法
    async fn send_request_with_body(
        &self,
        uri: &http::Uri,
        method: http::Method,
        body: Option<Bytes>,
    ) -> Result<http::Response<Bytes>> {
        eprintln!("send request: {:?} {:?}", method, uri);
        let mut send_request = self.send_request.lock().await;

        // 构建请求
        let mut req_builder = http::Request::builder().method(method).uri(uri);

        // 设置Content-Length头（如果有body）
        if let Some(ref body) = body {
            req_builder = req_builder.header(http::header::CONTENT_LENGTH, body.len());
        }

        // 完成请求构建
        let req = req_builder.body(())?;

        // 发送请求
        let mut stream = send_request.send_request(req).await?;

        // 发送请求体（如果有）
        if let Some(body) = body {
            stream.send_data(body).await?;
        }

        // 完成请求发送
        stream.finish().await?;

        // 接收响应
        let resp = stream.recv_response().await?;

        // 接收响应体
        let mut body_bytes = BytesMut::new();
        while let Some(chunk) = stream.recv_data().await? {
            body_bytes.extend_from_slice(chunk.chunk());
        }
        let body_bytes = body_bytes.freeze();

        // 构建完整的响应
        let mut resp_builder = http::Response::builder()
            .status(resp.status())
            .version(resp.version());

        // 复制所有响应头
        for (key, value) in resp.headers() {
            resp_builder = resp_builder.header(key, value);
        }

        let resp = resp_builder.body(body_bytes)?;

        Ok(resp)
    }

    /// 关闭客户端连接
    pub async fn close(self) -> Result<()> {
        // 关闭endpoint
        self.endpoint.close().await;

        // 等待驱动任务完成
        self.drive_task.await??;

        Ok(())
    }
}
