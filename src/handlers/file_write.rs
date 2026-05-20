use crate::handlers::TaskHandler;
use crate::model::WorkflowContext;
use async_trait::async_trait;
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
use std::sync::Arc;
use tracing::{debug, info, instrument};

pub struct FileWriteHandler;

impl FileWriteHandler {
    pub fn new_shared() -> crate::engine::SharedHandler {
        Arc::new(Self)
    }
}

#[async_trait]
impl TaskHandler for FileWriteHandler {
    #[instrument(name = "FileWriteTask", skip(self, ctx, properties))]
    async fn execute(
        &self,
        ctx: &mut WorkflowContext,
        properties: &HashMap<String, JsonValue>,
    ) -> Result<(), String> {
        let file_path = properties
            .get("file_path")
            .and_then(|v| v.as_str())
            .unwrap_or("output.txt");
        let input_var_name = properties
            .get("input_var")
            .and_then(|v| v.as_str())
            .ok_or("FILE_WRITE 节点缺失 input_var 配置")?;

        let content_value = ctx
            .variables
            .get(input_var_name)
            .ok_or(format!("在上下文中找不到变量: {}", input_var_name))?;

        let content_str = match content_value {
            JsonValue::String(s) => s.clone(),
            other => other.to_string(),
        };

        info!(file_path = %file_path, "文件节点正在将数据写入本地磁盘...");

        let mut file = File::create(file_path).map_err(|e| format!("创建文件失败: {}", e))?;
        file.write_all(content_str.as_bytes())
            .map_err(|e| format!("写入文件失败: {}", e))?;

        debug!(file_path = %file_path, "文件写入并固化成功！");
        Ok(())
    }
}
