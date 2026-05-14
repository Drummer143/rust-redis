use std::collections::HashMap;

pub enum Value {
    Integer(i64),
}

pub type DB = HashMap<String, Value>;