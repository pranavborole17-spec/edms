use edms::core::EdmsCore;
use edms::ops::collection_membership_ops::CollectionMembershipOps;
use edms::ops::view_ops::{ViewCatalogOps, ViewKind};
use edms::query_loader::QueryMap;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

#[derive(Debug, Deserialize)]
pub struct RetrievalRequest {
    pub collection: Option<String>,
    pub endpoint: Option<String>,
    #[serde(rename = "eqp-tag")]
    pub eqp_tag: Option<String>,
    pub history: Option<String>,
    #[serde(rename = "history_identifier")]
    pub history_identifier: Option<String>,
    pub db_path: Option<String>,
    pub storage_root: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct QpRecord {
    pub request: Value,
    pub response: Value,
    pub header: Value,
    #[serde(rename = "path-param")]
    pub path_param: Value,
}

pub fn retrieve(payload: Value) -> Value {
    let req: RetrievalRequest = match serde_json::from_value(payload.clone()) {
        Ok(req) => req,
        Err(e) => return error_value(100, "INVALID_REQUEST", &format!("invalid retrieval payload: {e}")),
    };
    let db_path = req.db_path.clone()
        .or_else(|| std::env::var("EDMS_DB_PATH").ok())
        .unwrap_or_else(|| "edms.db".into());
    let root = req.storage_root.as_deref().map(PathBuf::from)
        .or_else(|| std::env::var_os("EDMS_ROOT").map(PathBuf::from))
        .unwrap_or_else(crate::folder_manager::default_root_path);

    let history = req.history.as_deref().or(req.history_identifier.as_deref());
    let result = if req.collection.is_some() && req.endpoint.is_some() {
        retrieve_collection_endpoint(&db_path, &root, req.collection.as_deref().unwrap(), req.endpoint.as_deref().unwrap())
    } else if req.collection.is_some() && req.eqp_tag.is_some() {
        lookup_collection_tag(&db_path, req.collection.as_deref().unwrap(), req.eqp_tag.as_deref().unwrap())
    } else if history.is_some() && req.endpoint.is_some() {
        retrieve_history_endpoint(&db_path, &root, history.unwrap(), req.endpoint.as_deref().unwrap())
    } else {
        Err((101, "MISSING_PARAM".to_string(), "a supported retrieval mode is required".to_string()))
    };

    match result {
        Ok(value) => value,
        Err((code, name, detail)) => error_value(code, &name, &detail),
    }
}

fn error_value(code: i16, name: &str, detail: &str) -> Value {
    json!({
        "ok": false,
        "status": {"code": code, "name": name, "message": detail},
        "detail": detail
    })
}

fn open_core(db_path: &str) -> Result<EdmsCore, (i16, String, String)> {
    let core = EdmsCore::new(db_path);
    core.connect().map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't open database: {e:?}")))?;
    Ok(core)
}

fn collection_membership(db_path: &str, collection: &str) -> Result<CollectionMembershipOps, (i16, String, String)> {
    let catalog = ViewCatalogOps::new(db_path);
    catalog.initialize().map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't open collection catalog: {e:?}")))?;
    let row = catalog.get(ViewKind::Collections, collection)
        .map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read collection catalog: {e:?}")))?;
    let row = row.ok_or_else(|| (103, "INVALID_PARAM".into(), format!("Collection '{collection}' does not exist")))?;
    let path = row.1;
    let path = path.ok_or_else(|| (103, "INVALID_PARAM".into(), format!("Collection '{collection}' has no file")))?;
    let membership = CollectionMembershipOps::new(&path);
    membership.initialize().map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't open collection '{collection}': {e:?}")))?;
    Ok(membership)
}

fn lookup_collection_tag(db_path: &str, collection: &str, tag: &str) -> Result<Value, (i16, String, String)> {
    let membership = collection_membership(db_path, collection)?;
    let core = open_core(db_path)?;
    let mut endpoint_ids = Vec::new();
    for eid in membership.list_ids().map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read collection: {e:?}")))? {
        let count: i64 = core.cproc(
            "SELECT COUNT(*) FROM tags WHERE endpoint_id = ? AND tag = ?",
            &[&eid, &tag],
            |row| row.get(0),
        ).map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read tags: {e:?}")))?.first().copied().unwrap_or(0);
        if count > 0 {
            endpoint_ids.push(eid);
        }
    }
    let queries = QueryMap::load();
    let mut endpoints = Vec::new();
    let q = queries.get_endpoint_query("E2").ok_or((109, "INTERNAL_ERROR".into(), "query E2 is missing".into()))?;
    for eid in endpoint_ids {
        let rows: Vec<String> = core.cproc(q, &[&eid], |row| row.get(1))
            .map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read endpoint: {e:?}")))?;
        if let Some(endpoint) = rows.into_iter().next() {
            endpoints.push(edms::base_url::path_of(&endpoint));
        }
    }
    if endpoints.is_empty() {
        return Err((103, "INVALID_PARAM".into(), format!("EQP tag '{tag}' has no endpoints in collection '{collection}'")));
    }
    endpoints.sort();
    endpoints.dedup();
    Ok(json!({"ok": true, "count": endpoints.len(), "endpoints": endpoints}))
}

fn retrieve_collection_endpoint(db_path: &str, root: &Path, collection: &str, endpoint: &str) -> Result<Value, (i16, String, String)> {
    let membership = collection_membership(db_path, collection)?;
    let core = open_core(db_path)?;
    let queries = QueryMap::load();
    let eid = find_endpoint_id(&core, &queries, endpoint, &membership.list_ids().map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read collection: {e:?}")))?)?;
    retrieve_for_eid(&core, root, &eid)
}

fn retrieve_history_endpoint(db_path: &str, root: &Path, history: &str, endpoint: &str) -> Result<Value, (i16, String, String)> {
    let core = open_core(db_path)?;
    let queries = QueryMap::load();
    let mut history_ids: Vec<String> = Vec::new();

    // The History UI identifies a card by endpoint_id. The history table also
    // has an integer id for one individual row, so accept both as identifiers.
    if let Ok(n) = history.parse::<i64>() {
        history_ids = core.cproc(
            "SELECT DISTINCT endpoint_id FROM history WHERE id = ?",
            &[&n],
            |row| row.get(0),
        ).map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read history: {e:?}")))?;
    }
    if history_ids.is_empty() {
        history_ids = core.cproc(
            "SELECT DISTINCT endpoint_id FROM history WHERE endpoint_id = ?",
            &[&history],
            |row| row.get(0),
        ).map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read history: {e:?}")))?;
    }
    if history_ids.is_empty() {
        return Err((103, "INVALID_PARAM".into(), format!("History '{history}' does not exist")));
    }

    let endpoint_q = queries.get_endpoint_query("E3").ok_or((109, "INTERNAL_ERROR".into(), "query E3 is missing".into()))?;
    let endpoints: Vec<(String, String)> = core.cproc(endpoint_q, &[], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read endpoints: {e:?}")))?;
    let eid = endpoints.into_iter()
        .find(|(eid, endpoint_str)| {
            history_ids.contains(eid)
                && (endpoint_str == endpoint || edms::base_url::path_of(endpoint_str) == endpoint)
        })
        .map(|(eid, _)| eid)
        .ok_or_else(|| (103, "INVALID_PARAM".into(), format!("Endpoint '{endpoint}' was not found in History '{history}'")))?;
    retrieve_for_eid(&core, root, &eid)
}

fn find_endpoint_id(core: &EdmsCore, queries: &QueryMap, endpoint: &str, allowed_ids: &[String]) -> Result<String, (i16, String, String)> {
    let q = queries.get_endpoint_query("E3").ok_or((109, "INTERNAL_ERROR".into(), "query E3 is missing".into()))?;
    let rows: Vec<(String, String)> = core.cproc(q, &[], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read endpoints: {e:?}")))?;
    rows.into_iter()
        .find(|(eid, endpoint_str)| {
            let path_match = edms::base_url::path_of(endpoint_str) == endpoint;
            (endpoint_str == endpoint || path_match) && allowed_ids.contains(eid)
        })
        .map(|(eid, _)| eid)
        .ok_or_else(|| (103, "INVALID_PARAM".into(), format!("Endpoint '{endpoint}' was not found in the collection")))
}

fn read_json(path: &Path) -> Value {
    match std::fs::read_to_string(path) {
        Ok(text) => serde_json::from_str(&text).unwrap_or(Value::String(text)),
        Err(_) => Value::Null,
    }
}

fn retrieve_for_eid(core: &EdmsCore, root: &Path, eid: &str) -> Result<Value, (i16, String, String)> {
    let rows: Vec<(i32, Option<String>)> = core.cproc(
        "SELECT request_number, file_path FROM request_metadata WHERE endpoint_id = ? ORDER BY request_number",
        &[&eid],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).map_err(|e| (109, "INTERNAL_ERROR".into(), format!("can't read QP metadata: {e:?}")))?;

    let dir = root.join("storage").join("globalEQPData").join(eid);
    let mut qps = Vec::<QpRecord>::new();
    let mut numbered = Map::<String, Value>::new();

    for (request_number, request_file) in rows {
        let request_path = request_file.as_ref()
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .unwrap_or_else(|| dir.join(format!("{eid}-request-{request_number}.json")));
        let response_path = dir.join(format!("{eid}-response-{request_number}.json"));
        let headers_path = dir.join(format!("{eid}-headers-{request_number}.json"));

        let record = QpRecord {
            request: read_json(&request_path),
            response: read_json(&response_path),
            header: read_json(&headers_path),
            path_param: Value::Object(Map::new()),
        };
        numbered.insert((qps.len() + 1).to_string(), serde_json::to_value(&record).unwrap_or(Value::Null));
        qps.push(record);
    }

    let mut out = serde_json::to_value(&json!({
        "ok": true,
        "count": qps.len(),
        "qps": qps
    })).unwrap_or(Value::Null);
    if let Some(obj) = out.as_object_mut() {
        obj.extend(numbered);
    }
    Ok(out)
}

pub fn lookup_tag(payload: Value) -> Value {
    let req: RetrievalRequest = match serde_json::from_value(payload) {
        Ok(req) => req,
        Err(e) => return error_value(100, "INVALID_REQUEST", &format!("invalid tag lookup payload: {e}")),
    };
    let db_path = req.db_path.clone()
        .or_else(|| std::env::var("EDMS_DB_PATH").ok())
        .unwrap_or_else(|| "edms.db".into());
    match (req.collection.as_deref(), req.eqp_tag.as_deref()) {
        (Some(collection), Some(tag)) if !collection.trim().is_empty() && !tag.trim().is_empty() =>
            lookup_collection_tag(&db_path, collection.trim(), tag.trim()).unwrap_or_else(|(code, name, detail)| error_value(code, &name, &detail)),
        _ => error_value(101, "MISSING_PARAM", "collection and eqp-tag are required"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Scratch {
        _dir: tempfile::TempDir,
        db: String,
        root: PathBuf,
    }

    fn scratch() -> Scratch {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        crate::folder_manager::verify_and_init(&root).unwrap();
        let db = dir.path().join("edms.db").display().to_string();
        let core = EdmsCore::new(&db);
        core.connect().unwrap();
        edms::schema::initialize_schema_from_core(&core).unwrap();
        Scratch { _dir: dir, db, root }
    }

    fn add_collection(s: &Scratch, name: &str, endpoint_ids: &[&str]) {
        let catalog = ViewCatalogOps::new(&s.db);
        catalog.initialize().unwrap();
        let file = s.root.join("storage").join("collections").join(format!("{name}.sqlite"));
        catalog.register(ViewKind::Collections, name, Some(file.to_string_lossy().as_ref()), None).unwrap();
        let membership = CollectionMembershipOps::new(file.to_string_lossy().as_ref());
        membership.initialize().unwrap();
        for eid in endpoint_ids {
            membership.add(eid).unwrap();
        }
    }

    fn add_endpoint(s: &Scratch, eid: &str, endpoint: &str, tags: &[&str]) {
        let core = EdmsCore::new(&s.db);
        core.connect().unwrap();
        core.proc(
            "INSERT INTO endpoints (endpoint_id, endpoint_str, annotation, method) VALUES (?, ?, NULL, 'GET')",
            &[&eid, &endpoint],
        ).unwrap();
        for tag in tags {
            core.proc("INSERT INTO tags (endpoint_id, tag) VALUES (?, ?)", &[&eid, tag]).unwrap();
        }
    }

    fn add_qps(s: &Scratch, eid: &str, count: i32) {
        let core = EdmsCore::new(&s.db);
        core.connect().unwrap();
        let dir = s.root.join("storage").join("globalEQPData").join(eid);
        std::fs::create_dir_all(&dir).unwrap();
        for n in 1..=count {
            let request = json!({"n": n});
            let response = json!({"ok": n});
            let headers = json!({"request_headers":{"X-N":n.to_string()},"response_headers":{"content-type":"application/json"}});
            let request_path = dir.join(format!("{eid}-request-{n}.json"));
            let response_path = dir.join(format!("{eid}-response-{n}.json"));
            let headers_path = dir.join(format!("{eid}-headers-{n}.json"));
            std::fs::write(&request_path, serde_json::to_vec(&request).unwrap()).unwrap();
            std::fs::write(&response_path, serde_json::to_vec(&response).unwrap()).unwrap();
            std::fs::write(&headers_path, serde_json::to_vec(&headers).unwrap()).unwrap();
            core.proc(
                "INSERT INTO request_metadata (endpoint_id, request_number, file_path, method) VALUES (?, ?, ?, 'GET')",
                &[&eid, &n, &request_path.to_string_lossy().as_ref()],
            ).unwrap();
            core.proc(
                "INSERT INTO response_metadata (endpoint_id, request_number, file_path, status_code, response_time_ms) VALUES (?, ?, ?, 200, 10)",
                &[&eid, &n, &response_path.to_string_lossy().as_ref()],
            ).unwrap();
        }
    }

    fn add_history(s: &Scratch, eid: &str) -> i64 {
        let core = EdmsCore::new(&s.db);
        core.connect().unwrap();
        core.proc(
            "INSERT INTO history (endpoint_id, action, details, base_url) VALUES (?, 'test', 'mock history', 'https://api.example.test')",
            &[&eid],
        ).unwrap();
        let ids: Vec<i64> = core.cproc(
            "SELECT id FROM history WHERE endpoint_id = ? ORDER BY id DESC LIMIT 1",
            &[&eid],
            |row| row.get(0),
        ).unwrap();
        ids[0]
    }

    #[test]
    fn history_endpoint_id_returns_qps_for_the_history_card() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "https://api.example.test/air-quality", &[]);
        add_qps(&s, "E0001-AAA", 2);
        add_history(&s, "E0001-AAA");

        let result = retrieve(json!({
            "history": "E0001-AAA",
            "endpoint": "/air-quality",
            "db_path": s.db,
            "storage_root": s.root
        }));

        assert_eq!(result["ok"], true);
        assert_eq!(result["count"], 2);
        assert_eq!(result["qps"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn history_numeric_row_id_returns_the_matching_endpoint_qps() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "https://api.example.test/air-quality", &[]);
        add_qps(&s, "E0001-AAA", 1);
        let history_id = add_history(&s, "E0001-AAA");

        let result = retrieve(json!({
            "history": history_id.to_string(),
            "endpoint": "/air-quality",
            "db_path": s.db,
            "storage_root": s.root
        }));

        assert_eq!(result["ok"], true);
        assert_eq!(result["count"], 1);
    }

    #[test]
    fn missing_history_or_endpoint_returns_an_error() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "/air-quality", &[]);
        add_qps(&s, "E0001-AAA", 1);
        add_history(&s, "E0001-AAA");

        let missing_history = retrieve(json!({
            "history": "missing-history",
            "endpoint": "/air-quality",
            "db_path": s.db,
            "storage_root": s.root
        }));
        assert_eq!(missing_history["ok"], false);
        assert_eq!(missing_history["status"]["code"], 103);

        let missing_endpoint = retrieve(json!({
            "history": "E0001-AAA",
            "endpoint": "/missing",
            "db_path": s.db,
            "storage_root": s.root
        }));
        assert_eq!(missing_endpoint["ok"], false);
        assert_eq!(missing_endpoint["status"]["code"], 103);
    }

    #[test]
    fn collection_endpoint_returns_one_and_multiple_qps() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "https://api.example.test/air-quality", &["weather"]);
        add_collection(&s, "Weather APIs", &["E0001-AAA"]);
        add_qps(&s, "E0001-AAA", 2);

        let one = retrieve(json!({
            "collection": "Weather APIs",
            "endpoint": "/air-quality",
            "db_path": s.db,
            "storage_root": s.root
        }));
        assert_eq!(one["ok"], true);
        assert_eq!(one["count"], 2);
        assert_eq!(one["1"]["request"], json!({"n":1}));
        assert_eq!(one["2"]["response"], json!({"ok":2}));
        assert_eq!(one["qps"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn collection_endpoint_with_no_qps_returns_empty() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "/air-quality", &[]);
        add_collection(&s, "Weather APIs", &["E0001-AAA"]);

        let result = retrieve(json!({
            "collection": "Weather APIs",
            "endpoint": "/air-quality",
            "db_path": s.db,
            "storage_root": s.root
        }));
        assert_eq!(result["ok"], true);
        assert_eq!(result["count"], 0);
        assert_eq!(result["qps"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn collection_tag_returns_matching_endpoint_paths() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "https://api.example.test/air-quality", &["weather"]);
        add_endpoint(&s, "E0002-BBB", "https://api.example.test/forecast", &["weather"]);
        add_endpoint(&s, "E0003-CCC", "https://api.example.test/users", &["auth"]);
        add_collection(&s, "Weather APIs", &["E0001-AAA", "E0002-BBB", "E0003-CCC"]);

        let result = lookup_tag(json!({
            "collection": "Weather APIs",
            "eqp-tag": "weather",
            "db_path": s.db
        }));
        assert_eq!(result["ok"], true);
        assert_eq!(result["count"], 2);
        assert_eq!(result["endpoints"], json!(["/air-quality", "/forecast"]));
    }

    #[test]
    fn missing_collection_and_missing_endpoint_are_errors() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "/air-quality", &[]);
        add_collection(&s, "Weather APIs", &["E0001-AAA"]);

        let missing_collection = retrieve(json!({
            "collection": "Unknown",
            "endpoint": "/air-quality",
            "db_path": s.db,
            "storage_root": s.root
        }));
        assert_eq!(missing_collection["ok"], false);
        assert_eq!(missing_collection["status"]["code"], 103);

        let missing_endpoint = retrieve(json!({
            "collection": "Weather APIs",
            "endpoint": "/missing",
            "db_path": s.db,
            "storage_root": s.root
        }));
        assert_eq!(missing_endpoint["ok"], false);
        assert_eq!(missing_endpoint["status"]["code"], 103);
    }

    #[test]
    fn missing_tag_in_collection_is_an_error() {
        let s = scratch();
        add_endpoint(&s, "E0001-AAA", "/air-quality", &["weather"]);
        add_collection(&s, "Weather APIs", &["E0001-AAA"]);

        let result = lookup_tag(json!({
            "collection": "Weather APIs",
            "eqp-tag": "missing",
            "db_path": s.db
        }));
        assert_eq!(result["ok"], false);
        assert_eq!(result["status"]["code"], 103);
    }
}
