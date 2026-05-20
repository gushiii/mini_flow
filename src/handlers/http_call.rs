use crate::handlers::TaskHandler;
use crate::model::WorkflowContext;
use async_trait::async_trait;
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, instrument};

#[derive(Default)]
pub struct HttpCallHandler {
    client: reqwest::Client,
}

impl HttpCallHandler {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }

    pub fn new_shared() -> crate::engine::SharedHandler {
        Arc::new(Self::new())
    }
}

#[async_trait]
impl TaskHandler for HttpCallHandler {
    #[instrument(name = "HttpCallTask", skip(self, ctx, properties))]
    async fn execute(
        &self,
        ctx: &mut WorkflowContext,
        properties: &HashMap<String, JsonValue>,
    ) -> Result<(), String> {
        let base_url = properties
            .get("url")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "HTTP_CALL 节点配置错误：缺失 url 参数".to_string())?;

        let method = properties
            .get("method")
            .and_then(|v| v.as_str())
            .unwrap_or("GET")
            .to_uppercase();
        let output_var = properties
            .get("output_var")
            .and_then(|v| v.as_str())
            .unwrap_or("http_response");

        let mut final_url = base_url.to_string();

        if let Some(params) = properties.get("params") {
            if let Some(obj) = params.as_object() {
                debug!(params = ?params, "开始动态拼接 URL 查询参数");
                let mut query_pairs = Vec::new();
                for (k, v) in obj {
                    let val_str = match v {
                        JsonValue::String(s) => s.clone(),
                        JsonValue::Number(n) => n.to_string(),
                        JsonValue::Bool(b) => b.to_string(),
                        _ => v.to_string(),
                    };
                    let encoded_key = urlencoding::encode(k);
                    let encoded_val = urlencoding::encode(&val_str);
                    query_pairs.push(format!("{}={}", encoded_key, encoded_val));
                }
                if !query_pairs.is_empty() {
                    let query_string = query_pairs.join("&");
                    if final_url.contains('?') {
                        final_url.push('&');
                    } else {
                        final_url.push('?');
                    }
                    final_url.push_str(&query_string);
                }
            } else {
                return Err("HTTP_CALL 配置错误：'params' 必须是一个 JSON 对象格式".to_string());
            }
        }

        info!(method = %method, url = %final_url, "🌐 [网络 IO] 正式发起 Internet 真实网络请求...");

        let mut request_builder = match method.as_str() {
            "GET" => self.client.get(&final_url),
            "POST" => self.client.post(&final_url),
            "PUT" => self.client.put(&final_url),
            "DELETE" => self.client.delete(&final_url),
            _ => return Err(format!("不支持的 HTTP 动作类型: {}", method)),
        };

        if let Some(body) = properties.get("body") {
            if method == "GET" {
                return Err("HTTP_CALL 安全拦截：禁止在 GET 请求中携带请求体(body)".to_string());
            }
            debug!(body = ?body, "动态绑定请求体 (Request Body JSON)");
            request_builder = request_builder.json(body);
        }

        request_builder = request_builder
            .header("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
            .header("Accept", "application/json");

        let response = request_builder
            .send()
            .await
            .map_err(|e| format!("网络通信中断，请检查联网状态: {}", e))?;

        let status = response.status();
        if !status.is_success() {
            let err_body = response.text().await.unwrap_or_default();
            error!(status = %status, body = %err_body, "服务器拒绝请求或返回非200状态码");
            return Err(format!(
                "服务器报错状态码 [{}], 返回响应: {}",
                status, err_body
            ));
        }

        let text_body = response
            .text()
            .await
            .map_err(|e| format!("读取报文失败: {}", e))?;

        let response_json: JsonValue = serde_json::from_str(&text_body).map_err(|e| {
            error!(raw_text = %text_body, "接口返回的绝非 JSON 格式！");
            format!(
                "反序列化响应失败。实际返回文本首部为: [{}], 错误细节: {}",
                text_body.chars().take(100).collect::<String>(),
                e
            )
        })?;

        ctx.variables.insert(output_var.to_string(), response_json);
        debug!(output_var = %output_var, "响应数据已固化至全局变量池");

        Ok(())
    }
}
