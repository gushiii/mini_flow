use crate::engine::registry::EngineRegistry;
use crate::engine::storage::WorkflowStorage;
use crate::model::{WorkflowContext, WorkflowDefinition, WorkflowNode};
use std::collections::HashMap;
use tracing::{error, info, instrument};

pub struct SingleTrackEngine {
    registry: EngineRegistry,
    storage: WorkflowStorage,
}

struct ExecutionTask {
    pub node_id: String,
    pub path_history: Vec<String>,
}

impl SingleTrackEngine {
    pub fn new(registry: EngineRegistry, db_path: &str) -> Self {
        Self {
            registry,
            storage: WorkflowStorage::new(db_path),
        }
    }

    #[instrument(name = "DynamicEngine", skip(self, def, ctx), fields(workflow_id = %def.id))]
    pub async fn execute_workflow(
        &self,
        def: &WorkflowDefinition,
        ctx: &mut WorkflowContext,
    ) -> Result<(), String> {
        info!("🚀 通用引擎：正在初始拓扑网络与 Durable 防御底座...");

        let nodes_map: HashMap<String, &WorkflowNode> =
            def.nodes.iter().map(|n| (n.id.clone(), n)).collect();
        let mut in_degrees: HashMap<String, usize> = HashMap::new();
        for node in &def.nodes {
            in_degrees.insert(node.id.clone(), 0);
        }
        for edge in &def.edges {
            if let Some(deg) = in_degrees.get_mut(&edge.target) {
                *deg += 1;
            }
        }

        let mut start_tasks = Vec::new();

        if let Ok(Some((resume_node_id, path_history, saved_variables))) =
            self.storage.load_checkpoint(&def.id)
        {
            ctx.variables = saved_variables;
            start_tasks.push(ExecutionTask {
                node_id: resume_node_id,
                path_history,
            });
        } else {
            let mut s_nodes: Vec<String> = in_degrees
                .iter()
                .filter(|&(_, &deg)| deg == 0)
                .map(|(id, _)| id.clone())
                .collect();

            if s_nodes.is_empty() && !def.nodes.is_empty() {
                s_nodes.push(def.nodes[0].id.clone());
            }

            start_tasks = s_nodes
                .into_iter()
                .map(|id| ExecutionTask {
                    node_id: id,
                    path_history: Vec::new(),
                })
                .collect();
        }

        let mut queue = start_tasks;

        while !queue.is_empty() {
            let current_task = queue.remove(0);
            let current_id = current_task.node_id;
            let mut current_history = current_task.path_history;

            if current_history.contains(&current_id) {
                current_history.push(current_id.clone());
                let err_loop = format!(
                    "🚨 [安全熔断] 遭遇运行期死循环: [{}]",
                    current_history.join(" -> ")
                );
                error!("{}", err_loop);
                return Err(err_loop);
            }

            let node = nodes_map.get(&current_id).ok_or("边指向了空节点")?;

            self.storage
                .save_checkpoint(&def.id, &current_id, &current_history, &ctx.variables)?;

            let node_span =
                tracing::info_span!("AtomRuntime", node_id = %node.id, type = %node.node_type);
            let _enter = node_span.enter();

            if let Some(handler) = self.registry.get_handler(&node.node_type) {
                handler.execute(ctx, &node.properties).await?;
            } else {
                return Err(format!("未安装的插件: {}", node.node_type));
            }

            current_history.push(current_id.clone());

            let last_condition_res = ctx
                .variables
                .get("_last_step_condition")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let target_handle_string = if last_condition_res {
                "true".to_string()
            } else {
                "false".to_string()
            };

            for edge in &def.edges {
                if edge.source == current_id {
                    let should_propagate = match &edge.source_handle {
                        None => true,
                        Some(handle) if handle == &target_handle_string => true,
                        Some(_) => false,
                    };

                    if should_propagate {
                        queue.push(ExecutionTask {
                            node_id: edge.target.clone(),
                            path_history: current_history.clone(),
                        });
                    }
                }
            }
        }

        self.storage.clear_checkpoint(&def.id);
        info!("🏁 网络拓扑路径执行完毕，Durable 持久化历史锁仓已释放。");
        Ok(())
    }
}
