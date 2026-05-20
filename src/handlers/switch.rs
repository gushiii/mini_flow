use crate::handlers::TaskHandler;
use crate::model::WorkflowContext;
use async_trait::async_trait;
use cel_interpreter::{Context as CelContext, Program, Value as CelValue};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, instrument};

pub struct SwitchHandler;

impl SwitchHandler {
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

#[async_trait]
impl TaskHandler for SwitchHandler {
    #[instrument(name = "SwitchTask", skip(self, ctx, properties))]
    async fn execute(
        &self,
        ctx: &mut WorkflowContext,
        properties: &HashMap<String, JsonValue>,
    ) -> Result<(), String> {
        let condition_expr = properties
            .get("condition")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "SWITCH 节点配置错误：缺失 condition 条件表达式".to_string())?;

        debug!(condition = %condition_expr, "开始编译 SWITCH 节点的条件表达式...");
        let program = Program::compile(condition_expr)
            .map_err(|e| format!("SWITCH 条件语法编译错误: {:?}", e))?;

        let mut cel_ctx = CelContext::default();
        for (k, v) in &ctx.variables {
            cel_ctx.add_variable(k.clone(), json_to_cel(v));
        }

        let cel_result = program
            .execute(&cel_ctx)
            .map_err(|e| format!("SWITCH 条件运行时计算错误: {:?}", e))?;

        let is_match = match cel_result {
            CelValue::Bool(b) => b,
            other => {
                error!(actual_type = ?other, "SWITCH 节点表达式必须返回布尔值(true/false)，请检查前端配置");
                return Err("SWITCH 节点表达式返回的不是布尔类型".to_string());
            }
        };

        ctx.variables.insert(
            "_last_step_condition".to_string(),
            JsonValue::Bool(is_match),
        );

        info!(condition = %condition_expr, decision_passed = %is_match, "🎛️ [选择开关评估成功] 目标出口标签已激活");
        Ok(())
    }
}
