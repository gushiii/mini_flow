use rusqlite::{Connection, params};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use tracing::{debug, error, info};

type StorageItemTuple = (String, Vec<String>, HashMap<String, JsonValue>);

pub struct WorkflowStorage {
    db_path: String,
}

impl WorkflowStorage {
    pub fn new(db_path: &str) -> Self {
        let s = Self {
            db_path: db_path.to_string(),
        };
        if let Err(e) = s.init_db() {
            error!(err = ?e, "初始化 SQLite 持久化数据库失败");
        }
        s
    }

    fn init_db(&self) -> Result<(), rusqlite::Error> {
        let conn = Connection::open(&self.db_path)?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS workflow_checkpoints (
                workflow_id TEXT PRIMARY KEY,
                current_node_id TEXT NOT NULL,
                path_history TEXT NOT NULL,
                variables TEXT NOT NULL,
                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )",
            [],
        )?;
        debug!("SQLite 持久化存储表结构校验/初始化成功");
        Ok(())
    }

    pub fn save_checkpoint(
        &self,
        workflow_id: &str,
        node_id: &str,
        history: &[String],
        variables: &HashMap<String, JsonValue>,
    ) -> Result<(), String> {
        let conn = Connection::open(&self.db_path).map_err(|e| e.to_string())?;

        let history_json = serde_json::to_string(history).map_err(|e| e.to_string())?;
        let variables_json = serde_json::to_string(variables).map_err(|e| e.to_string())?;

        conn.execute(
            "INSERT INTO workflow_checkpoints (workflow_id, current_node_id, path_history, variables, updated_at)
             VALUES (?1, ?2, ?3, ?4, CURRENT_TIMESTAMP)
             ON CONFLICT(workflow_id) DO UPDATE SET
                current_node_id = excluded.current_node_id,
                path_history = excluded.path_history,
                variables = excluded.variables,
                updated_at = CURRENT_TIMESTAMP",
            params![workflow_id, node_id, history_json, variables_json],
        ).map_err(|e| format!("固化检查点失败: {}", e))?;

        debug!(node_id = %node_id, "💾 [Durable Sync] 检查点状态成功强制固化至本地磁盘");
        Ok(())
    }

    pub fn load_checkpoint(&self, workflow_id: &str) -> Result<Option<StorageItemTuple>, String> {
        let conn = Connection::open(&self.db_path).map_err(|e| e.to_string())?;
        let mut stmt = conn.prepare("SELECT current_node_id, path_history, variables FROM workflow_checkpoints WHERE workflow_id = ?1")
            .map_err(|e| e.to_string())?;

        let mut rows = stmt
            .query(params![workflow_id])
            .map_err(|e| e.to_string())?;

        if let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let current_node_id: String = row.get(0).map_err(|e| e.to_string())?;
            let history_str: String = row.get(1).map_err(|e| e.to_string())?;
            let variables_str: String = row.get(2).map_err(|e| e.to_string())?;

            let history: Vec<String> =
                serde_json::from_str(&history_str).map_err(|e| e.to_string())?;
            let variables: HashMap<String, JsonValue> =
                serde_json::from_str(&variables_str).map_err(|e| e.to_string())?;

            info!(workflow_id = %workflow_id, resume_node = %current_node_id, "🔌 [Durable Resume] 成功检测中断痕迹，正在进行原位续传...");
            return Ok(Some((current_node_id, history, variables)));
        }

        Ok(None)
    }

    pub fn clear_checkpoint(&self, workflow_id: &str) {
        if let Ok(conn) = Connection::open(&self.db_path) {
            let _ = conn.execute(
                "DELETE FROM workflow_checkpoints WHERE workflow_id = ?1",
                params![workflow_id],
            );
            debug!(workflow_id = %workflow_id, "工作流圆满收敛，持久化历史断点已清理");
        }
    }
}
