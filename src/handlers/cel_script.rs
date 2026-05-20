use crate::handlers::TaskHandler;
use crate::model::WorkflowContext;
use async_trait::async_trait;
use cel_interpreter::{Context as CelContext, Program, Value as CelValue};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, instrument};

pub struct CelScriptHandler;

impl CelScriptHandler {
    pub fn new_shared() -> crate::engine::SharedHandler {
        Arc::new(Self)
    }
}

fn json_to_cel(json_val: &JsonValue) -> CelValue {
    match json_val {
        JsonValue::Null => CelValue::Null,
        JsonValue::Bool(b) => CelValue::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                CelValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                CelValue::UInt(u)
            } else if let Some(f) = n.as_f64() {
                CelValue::Float(f)
            } else {
                CelValue::Null
            }
        }
        JsonValue::String(s) => CelValue::String(std::sync::Arc::new(s.clone())),
        JsonValue::Array(arr) => {
            CelValue::List(std::sync::Arc::new(arr.iter().map(json_to_cel).collect()))
        }
        JsonValue::Object(map) => {
            let mut cel_map = std::collections::HashMap::new();
            for (sub_k, sub_v) in map {
                let key = cel_interpreter::objects::Key::String(std::sync::Arc::new(sub_k.clone()));
                cel_map.insert(key, json_to_cel(sub_v));
            }
            CelValue::Map(cel_interpreter::objects::Map::from(cel_map))
        }
    }
}

fn cel_to_json(cel_val: &CelValue) -> JsonValue {
    match cel_val {
        CelValue::Null => JsonValue::Null,
        CelValue::Bool(b) => JsonValue::Bool(*b),
        CelValue::Int(i) => serde_json::json!(i),
        CelValue::UInt(u) => serde_json::json!(u),
        CelValue::Float(f) => serde_json::json!(f),
        CelValue::String(s) => JsonValue::String((**s).clone()),
        CelValue::Bytes(b) => serde_json::json!(b.to_vec()),
        CelValue::List(list) => JsonValue::Array(list.iter().map(cel_to_json).collect()),
        CelValue::Map(inner_cel_map) => {
            let debug_str = format!("{:?}", inner_cel_map);
            debug!(map_content = %debug_str, "正在提取工作流动态计算出的映射快照");
            serde_json::json!({ "__type": "CEL_Map", "snapshot": debug_str })
        }
        _ => JsonValue::Null,
    }
}

#[async_trait]
impl TaskHandler for CelScriptHandler {
    #[instrument(name = "CelScriptTask", skip(self, ctx, properties))]
    async fn execute(
        &self,
        ctx: &mut WorkflowContext,
        properties: &HashMap<String, JsonValue>,
    ) -> Result<(), String> {
        let script = properties
            .get("script")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                error!("CEL 节点配置错误：缺失 script 脚本");
                "缺失 script 脚本".to_string()
            })?;

        let output_var = properties
            .get("output_var")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                error!("CEL 节点配置错误：缺失 output_var");
                "缺失 output_var".to_string()
            })?;

        debug!(script = script, "开始编译 CEL 表达式");
        let program = Program::compile(script).map_err(|e| {
            let err_msg = format!("CEL 语法编译错误: {:?}", e);
            error!("{}", err_msg);
            err_msg
        })?;

        let mut cel_ctx = CelContext::default();
        for (k, v) in &ctx.variables {
            cel_ctx.add_variable(k.clone(), json_to_cel(v));
        }

        let result = program.execute(&cel_ctx).map_err(|e| {
            let err_msg = format!("CEL 运行时执行错误: {:?}", e);
            error!("{}", err_msg);
            err_msg
        })?;

        let json_res = cel_to_json(&result);
        ctx.variables
            .insert(output_var.to_string(), json_res.clone());

        if let Some(b) = json_res.as_bool() {
            ctx.variables.insert(
                "_last_step_condition".to_string(),
                serde_json::Value::Bool(b),
            );
        }

        info!(
            script = script,
            output_var = output_var,
            "动态脚本表达式计算并保存成功"
        );
        Ok(())
    }
}
