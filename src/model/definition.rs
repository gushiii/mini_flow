use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct WorkflowNode {
    pub id: String,
    pub node_type: String,
    pub properties: HashMap<String, Value>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct WorkflowEdge {
    pub source: String,
    pub target: String,
    pub source_handle: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct WorkflowDefinition {
    pub id: String,
    pub nodes: Vec<WorkflowNode>,
    pub edges: Vec<WorkflowEdge>,
}
