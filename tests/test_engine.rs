use serde_json::json;

use mini_flow::handlers::cel_script::CelScriptHandler;
use mini_flow::handlers::http_call::HttpCallHandler;
use mini_flow::handlers::switch::SwitchHandler;
use mini_flow::{EngineRegistry, SingleTrackEngine, WorkflowContext, WorkflowDefinition};

fn setup_test_engine() -> SingleTrackEngine {
    let mut registry = EngineRegistry::default();
    registry.register("HTTP_CALL", HttpCallHandler::new_shared());
    registry.register("CEL_SCRIPT", CelScriptHandler::new_shared());
    registry.register("SWITCH", SwitchHandler::new_shared());
    SingleTrackEngine::new(registry, "mini_flow_durable.db")
}

#[tokio::test]
async fn test_dynamic_happy_path() {
    let engine = setup_test_engine();
    let definition: WorkflowDefinition = serde_json::from_value(json!({
        "id": "happy_flow",
        "nodes": [
            {
                "id": "node_start",
                "node_type": "HTTP_CALL",
                "properties": {
                    "url": "https://api.open-meteo.com/v1/forecast",
                    "method": "GET",
                    "params": {
                        "latitude": 22.25,
                        "longitude": 114.16,
                        "current": "temperature_2m,relative_humidity_2m"
                    },
                    "output_var": "w"
                }
            },
            { "id": "n2", "node_type": "SWITCH", "properties": { "condition": "weather.current.temperature_2m < 50.0" } }
        ],
        "edges": [
          { "source": "n1", "target": "n2", "source_handle": null }
        ]
    })).unwrap();

    let mut ctx = WorkflowContext::default();
    let result = engine.execute_workflow(&definition, &mut ctx).await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_dynamic_dead_loop_melting() {
    let engine = setup_test_engine();
    let definition: WorkflowDefinition = serde_json::from_value(json!({
        "id": "evil_loop_config",
        "nodes": [
            {
                "id": "node_start",
                "node_type": "HTTP_CALL",
                "properties": {
                    "url": "https://api.open-meteo.com/v1/forecast",
                    "method": "GET",
                    "params": {
                        "latitude": 22.25,
                        "longitude": 114.16,
                        "current": "temperature_2m,relative_humidity_2m"
                    },
                    "output_var": "w"
                }
            },
            {
                "id": "node_switch",
                "node_type": "SWITCH",
                "properties": { "condition": "w.current.temperature_2m < 60.0" }
            }
        ],
        "edges": [
            { "source": "node_start", "target": "node_switch", "source_handle": null },

            { "source": "node_switch", "target": "node_start", "source_handle": "true" }
        ]
    }))
    .unwrap();

    let mut ctx = WorkflowContext::default();
    let result = engine.execute_workflow(&definition, &mut ctx).await;

    assert!(
        result.is_err(),
        "错误：动态死循环未能被拦截，引发了无限递归！"
    );

    let err_msg = result.unwrap_err();
    assert!(err_msg.contains("安全熔断"));
    assert!(err_msg.contains("node_start -> node_switch -> node_start"));
}
