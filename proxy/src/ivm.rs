use crate::diff::{ColumnDef, Row};
use crate::state::{SettleWindow, WatchExecResult};
use serde::Deserialize;

/// JSON payload returned by `SELECT kyber.ivm_sql_register(...)`.
#[derive(Debug, Clone, Deserialize)]
pub struct IvmSqlRegisterReply {
    pub supported: bool,
    #[serde(default)]
    #[allow(dead_code)]
    pub reason: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub view_id: i64,
    #[serde(default)]
    pub rel_oids: Vec<u32>,
    #[serde(default)]
    pub cols: Vec<ColumnDef>,
    #[serde(default)]
    pub rows: Vec<Row>,
    #[serde(default)]
    pub csn: u64,
    #[serde(default)]
    pub settle: Option<SettleWindow>,
}

impl IvmSqlRegisterReply {
    pub fn into_watch_exec_result(self) -> WatchExecResult {
        WatchExecResult {
            csn: self.csn,
            locks: 0,
            cols: self.cols,
            rows: self.rows,
            mode: Some("ivm".to_string()),
            readset: None,
            rerun: false,
            settle: self.settle,
        }
    }
}

/// JSON payload returned by `SELECT kyber.ivm_sql_sync(...)`.
#[derive(Debug, Clone, Deserialize)]
pub struct IvmSqlSyncReply {
    #[allow(dead_code)]
    pub view_id: i64,
    #[serde(default)]
    pub overrun: bool,
    #[serde(default)]
    pub cols: Vec<ColumnDef>,
    #[serde(default)]
    pub rows: Vec<Row>,
    #[serde(default)]
    pub csn: u64,
    #[serde(default)]
    pub settle: Option<SettleWindow>,
}

impl IvmSqlSyncReply {
    pub fn into_watch_exec_result(self) -> WatchExecResult {
        WatchExecResult {
            csn: self.csn,
            locks: 0,
            cols: self.cols,
            rows: self.rows,
            mode: Some("ivm".to_string()),
            readset: None,
            rerun: false,
            settle: self.settle,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserializes_ivm_sql_register_and_sync_replies() {
        let reg_json = r#"{
            "supported": true,
            "view_id": 7,
            "rel_oids": [16384, 16390],
            "cols": [["grp", 25], ["s", 1700]],
            "rows": [["a", "10"], [null, null]],
            "csn": 42
        }"#;
        let reg: IvmSqlRegisterReply = serde_json::from_str(reg_json).unwrap();
        assert!(reg.supported);
        assert_eq!(reg.rel_oids, vec![16384, 16390]);
        let res = reg.into_watch_exec_result();
        assert_eq!(res.csn, 42);
        assert_eq!(res.mode.as_deref(), Some("ivm"));
        assert_eq!(res.cols, vec![("grp".to_string(), 25), ("s".to_string(), 1700)]);
        assert_eq!(
            res.rows,
            vec![
                vec![Some("a".to_string()), Some("10".to_string())],
                vec![None, None]
            ]
        );

        let sync_json = r#"{
            "view_id": 7,
            "overrun": false,
            "cols": [["grp", 25], ["s", 1700]],
            "rows": [["a", "25"]],
            "csn": 43
        }"#;
        let sync: IvmSqlSyncReply = serde_json::from_str(sync_json).unwrap();
        assert!(!sync.overrun);
        let res2 = sync.into_watch_exec_result();
        assert_eq!(res2.csn, 43);
        assert_eq!(res2.rows, vec![vec![Some("a".to_string()), Some("25".to_string())]]);
    }
}
