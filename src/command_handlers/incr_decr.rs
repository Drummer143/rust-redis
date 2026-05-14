use std::sync::Arc;

use tokio::sync::Mutex;

use crate::types::{DB, Value};

pub async fn handle_incr(map: &Arc<Mutex<DB>>, key: String) -> i64 {
    let mut map = map.lock().await;

    let value = match map.get(&key).unwrap_or(&Value::Integer(0)) {
        Value::Integer(v) => v + 1,
        _ => 0,
    };

    map.insert(key, Value::Integer(value));

    value
}

pub async fn handle_decr(map: &Arc<Mutex<DB>>, key: String) -> i64 {
    let mut map = map.lock().await;

    let value = match map.get(&key).unwrap_or(&Value::Integer(0)) {
        Value::Integer(v) => v - 1,
        _ => 0,
    };

    map.insert(key, Value::Integer(value));

    value
}