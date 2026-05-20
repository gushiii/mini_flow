use crate::handlers::TaskHandler;
use crate::model::WorkflowContext;
use async_trait::async_trait;
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, instrument};

pub struct EmailSendHandler;

impl EmailSendHandler {
    pub fn new_shared() -> crate::engine::SharedHandler {
        let shared: crate::engine::SharedHandler = Arc::new(Self);
        shared
    }
}

#[async_trait]
impl TaskHandler for EmailSendHandler {
    #[instrument(name = "EmailSendTask", skip(self, ctx, properties))]
    async fn execute(
        &self,
        ctx: &mut WorkflowContext,
        properties: &HashMap<String, JsonValue>,
    ) -> Result<(), String> {
        let smtp_server = properties
            .get("smtp_server")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                "EMAIL_SEND 节点配置错误：缺失 smtp_server 参数 (如 ://qq.com)".to_string()
            })?;

        let from_email = properties
            .get("from")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "EMAIL_SEND 节点配置错误：缺失 from 发件人邮箱".to_string())?;

        let password = properties
            .get("password")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "EMAIL_SEND 节点配置错误：缺失 password 授权码/密码".to_string())?;

        let to_email = properties
            .get("to")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "EMAIL_SEND 节点配置错误：缺失 to 收件人邮箱".to_string())?;

        let subject = properties
            .get("subject")
            .and_then(|v| v.as_str())
            .unwrap_or("工作流系统预警通知");
        let body_var_name = properties
            .get("body")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "EMAIL_SEND 节点配置错误：缺失 body 变量指向".to_string())?;

        let final_body = match ctx.variables.get(body_var_name) {
            Some(JsonValue::String(s)) => s.clone(),
            Some(other) => other.to_string(),
            None => body_var_name.to_string(),
        };

        info!(to = %to_email, subject = %subject, server = %smtp_server, "📧 [邮件 IO 触发] 正在向 SMTP 网关投递邮件...");

        let email = Message::builder()
            .from(
                from_email
                    .parse()
                    .map_err(|e| format!("发件人邮箱格式非法: {}", e))?,
            )
            .to(to_email
                .parse()
                .map_err(|e| format!("收件人邮箱格式非法: {}", e))?)
            .subject(subject)
            .header(lettre::message::header::ContentType::TEXT_PLAIN)
            .body(final_body)
            .map_err(|e| format!("构建邮件报文体失败: {}", e))?;

        let mailer = AsyncSmtpTransport::<lettre::Tokio1Executor>::relay(smtp_server)
            .map_err(|e| format!("连接 SMTP 服务器失败: {}", e))?
            .credentials(Credentials::new(
                from_email.to_string(),
                password.to_string(),
            ))
            .build();

        mailer.send(email).await.map_err(|e| {
            error!("邮件投递失败: {:?}", e);
            format!("邮件发送失败，请核对邮箱授权码: {}", e)
        })?;

        debug!("🎉 邮件投递成功！SMTP 网关已成功接收该邮件报文并下发。");
        Ok(())
    }
}
