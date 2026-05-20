use crate::model::WorkflowContext;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;

#[async_trait]
pub trait TaskHandler {
    async fn execute(
        &self,
        ctx: &mut WorkflowContext,
        properties: &HashMap<String, Value>,
    ) -> Result<(), String>;
}

pub mod cel_script;
pub mod email_send;
pub mod file_write;
pub mod http_call;
pub mod switch;
