use crate::handlers::TaskHandler;
use std::collections::HashMap;
use std::sync::Arc;

pub type SharedHandler = Arc<dyn TaskHandler + Send + Sync + 'static>;

#[derive(Default, Clone)]
pub struct EngineRegistry {
    pub handlers: HashMap<String, SharedHandler>,
}

impl EngineRegistry {
    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }

    pub fn register(&mut self, node_type: &str, handler: SharedHandler) {
        self.handlers.insert(node_type.to_string(), handler);
    }

    pub fn get_handler(&self, node_type: &str) -> Option<SharedHandler> {
        self.handlers.get(node_type).cloned()
    }
}
