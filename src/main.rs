use std::fs;
use tracing::{info, warn};

use mini_flow::handlers::cel_script::CelScriptHandler;
use mini_flow::handlers::email_send::EmailSendHandler;
use mini_flow::handlers::file_write::FileWriteHandler;
use mini_flow::handlers::http_call::HttpCallHandler;
use mini_flow::handlers::switch::SwitchHandler;
use mini_flow::{EngineRegistry, SingleTrackEngine, WorkflowContext, WorkflowDefinition};

#[tokio::main]
async fn main() -> Result<(), String> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("debug"))
        .with_target(false)
        .init();

    let mut registry = EngineRegistry::default();
    let db_file_path = "mini_flow_durable.db";

    registry.register("HTTP_CALL", HttpCallHandler::new_shared());
    registry.register("CEL_SCRIPT", CelScriptHandler::new_shared());
    registry.register("FILE_WRITE", FileWriteHandler::new_shared());
    registry.register("EMAIL_SEND", EmailSendHandler::new_shared());
    registry.register("SWITCH", SwitchHandler::new_shared());

    let engine = SingleTrackEngine::new(registry, db_file_path);
    let config_path = "workflow_weather_alert.json";
    info!(config_file = %config_path, "📂 正在从磁盘动态加载工作流网状配置...");

    let json_content =
        fs::read_to_string(config_path).map_err(|e| format!("加载配置文件失败: {}", e))?;

    let workflow_def: WorkflowDefinition =
        serde_json::from_str(&json_content).map_err(|e| format!("解析 JSON 失败: {}", e))?;

    let mut context = WorkflowContext::default();
    info!(workflow_id = %workflow_def.id, "🚀 流程引擎启动...");

    match engine.execute_workflow(&workflow_def, &mut context).await {
        Ok(_) => {
            info!("=== 💾 最终状态核验 ===");
            let last_res = context
                .variables
                .get("_last_step_condition")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if last_res {
                info!("✅ 流程引擎切流向 [true 预警分支]。");
            } else {
                warn!("☀️ 流程引擎切流向 [false 常规分支]。");
            }
        }
        Err(_err_msg) => {
            warn!(
                "⚠️ 工作流在运行期间遭遇了熔断终止。详情请回溯查看上方的 ERROR 级安全结构化日志。"
            );
            std::process::exit(1);
        }
    }

    Ok(())
}
