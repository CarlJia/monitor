//! 公开主题的通用插件挂载点接口。
//!
//! 主题不认识任何插件:它只按自己的布局向固定挂载点(slot)取「通用 UI 片段」,
//! 由宿主任意聚合所有声明了 `[theme]` 且包含该槽位的已启用插件。每个插件经
//! `render_theme_slot` 导出返回片段内容(标签、数值、文案),宿主只负责调用、
//! 校验、按节点聚合与缓存;这里没有任何插件专属字段或业务口径。

use std::collections::HashMap;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tracing::warn;

use crate::auth::authed;
use crate::db::Node;
use crate::plugin::{THEME_PROTOCOL_VERSION, THEME_SLOTS};
use crate::{api_plugins, App, Shared};

/// 一次主题片段响应的缓存:键 = (slot, 是否管理视图, 目标节点 id 列表),
/// 值 = (生成毫秒, 响应)。短 TTL 避免页面每次打开都进 wasm,又不至于让插件
/// 数据改了长时间看不到。
pub type ThemeCache = std::sync::Mutex<HashMap<(String, bool, Vec<i64>), (i64, Value)>>;

const CACHE_TTL_MS: i64 = 30_000;
const CACHE_MAX_ENTRIES: usize = 256;
/// 单个节点在一个挂载点上最多聚合这么多片段(跨插件合计),防止插件数量放大响应。
const MAX_BLOCKS_PER_NODE: usize = 12;
const MAX_FACTS_PER_BLOCK: usize = 12;
const MAX_LABEL_CHARS: usize = 24;
const MAX_VALUE_CHARS: usize = 120;
const MAX_BADGE_CHARS: usize = 24;

#[derive(Deserialize)]
pub struct ThemeQuery {
    slot: String,
    node: Option<i64>,
}

/// `GET /api/theme/blocks?slot=<slot>[&node=<id>]`
///
/// - `node.detail` 需要 `node`:返回 `{"blocks":[...]}`,只含该节点;
/// - `node.card` 不接受 `node`:返回 `{"nodes":{"<id>":[...]}}`,只含非空节点。
///
/// 鉴权面与 `/api/nodes` 一致:匿名访客只能看到公开节点且要求公开页开启;管理
/// 会话可见全部节点。响应不含插件身份,也不含任何插件私有数据。
pub async fn theme_blocks(
    State(app): State<Shared>,
    headers: HeaderMap,
    Query(query): Query<ThemeQuery>,
) -> Response {
    let full = authed(&app, &headers);
    if !full && !app.public_page() {
        return (StatusCode::UNAUTHORIZED, "sign-in required").into_response();
    }
    let slot = query.slot.as_str();
    if !THEME_SLOTS.contains(&slot) {
        return (StatusCode::BAD_REQUEST, format!("未知主题挂载点 `{}`", query.slot)).into_response();
    }
    let nodes = match app.db.nodes() {
        Ok(nodes) => nodes,
        Err(e) => return crate::api::fail(e),
    };
    let visible: Vec<Node> = nodes.into_iter().filter(|n| full || n.public).collect();
    let targets: Vec<&Node> = match slot {
        "node.detail" => {
            let Some(id) = query.node else {
                return (StatusCode::BAD_REQUEST, "node.detail 需要 node 参数").into_response();
            };
            match visible.iter().find(|n| n.id == id) {
                Some(node) => vec![node],
                None => return (StatusCode::NOT_FOUND, "node not found").into_response(),
            }
        }
        "node.card" => {
            if query.node.is_some() {
                return (StatusCode::BAD_REQUEST, "node.card 不接受 node 参数").into_response();
            }
            visible.iter().collect()
        }
        _ => unreachable!("slot validated against THEME_SLOTS"),
    };

    let ids: Vec<i64> = targets.iter().map(|n| n.id).collect();
    let key = (slot.to_owned(), full, ids);
    let now = Utc::now().timestamp_millis();
    if let Some(cached) = cache_get(&app, &key, now) {
        return Json(cached).into_response();
    }

    let payload = build_blocks(&app, slot, &targets).await;
    cache_put(&app, key, now, &payload);
    Json(payload).into_response()
}

async fn build_blocks(app: &Shared, slot: &str, targets: &[&Node]) -> Value {
    let contributors = {
        let reg = app.plugins.read().unwrap_or_else(|e| e.into_inner());
        reg.theme_plugins(slot)
    };
    // 机器身份的另一半（见 db::node_basics）：宿主会复用被删节点的 id，插件
    // 据此判断自己的记录是否还属于当前这台机器。读不到就不带这一项（插件按
    // 「没给」处理）。
    let created: HashMap<i64, i64> = app
        .db
        .node_basics()
        .map(|rows| rows.into_iter().map(|(id, _, at)| (id, at)).collect())
        .unwrap_or_default();
    let summaries: Vec<Value> = targets
        .iter()
        .map(|n| {
            let mut summary = json!({
                "id": n.id,
                "name": n.name,
                "country": n.country,
                "public": n.public,
            });
            if let Some(at) = created.get(&n.id) {
                summary["created_at"] = json!(at);
            }
            summary
        })
        .collect();
    let context = json!({ "slot": slot, "nodes": summaries });
    let input = context.to_string();

    let mut per_node: HashMap<i64, Vec<Value>> = HashMap::new();
    for (row_id, plugin_id) in contributors {
        let bytes =
            match api_plugins::call_plugin_json(app.clone(), row_id, "render_theme_slot", input.as_bytes())
                .await
            {
                Ok(bytes) => bytes,
                Err(e) => {
                    warn!(plugin = %plugin_id, slot, "render_theme_slot 失败: {e:#}");
                    continue;
                }
            };
        if bytes.is_empty() {
            continue;
        }
        let value: Value = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(e) => {
                warn!(plugin = %plugin_id, slot, "render_theme_slot 响应不是合法 JSON: {e}");
                continue;
            }
        };
        merge_plugin_output(slot, &value, &plugin_id, targets, &mut per_node);
    }

    match slot {
        "node.card" => {
            let mut nodes = Map::new();
            for target in targets {
                if let Some(blocks) = per_node.remove(&target.id) {
                    if !blocks.is_empty() {
                        nodes.insert(target.id.to_string(), Value::Array(blocks));
                    }
                }
            }
            json!({
                "protocol": THEME_PROTOCOL_VERSION,
                "nodes": Value::Object(nodes),
            })
        }
        _ => {
            let blocks = targets.first().and_then(|n| per_node.remove(&n.id)).unwrap_or_default();
            json!({ "protocol": THEME_PROTOCOL_VERSION, "blocks": blocks })
        }
    }
}

/// 合并一个插件的输出。根形状不是 `{"nodes":{...}}` 时整份丢弃;单个节点下
/// 的片段逐条校验,非法片段丢弃并告警,合法片段受每节点总量上限约束。
fn merge_plugin_output(
    slot: &str,
    value: &Value,
    plugin_id: &str,
    targets: &[&Node],
    per_node: &mut HashMap<i64, Vec<Value>>,
) {
    let Some(nodes) = value.get("nodes").and_then(Value::as_object) else {
        warn!(plugin = %plugin_id, slot, "render_theme_slot 响应缺少 nodes 对象,已忽略");
        return;
    };
    for target in targets {
        let Some(raw_blocks) = nodes.get(&target.id.to_string()).and_then(Value::as_array) else {
            continue;
        };
        let entry = per_node.entry(target.id).or_default();
        for raw in raw_blocks {
            if entry.len() >= MAX_BLOCKS_PER_NODE {
                warn!(plugin = %plugin_id, slot, node = target.id, "主题片段超过每节点上限,多余部分丢弃");
                break;
            }
            match sanitize_block(slot, raw) {
                Some(block) => entry.push(block),
                None => warn!(plugin = %plugin_id, slot, node = target.id, "主题片段不合法,已丢弃"),
            }
        }
    }
}

/// 校验并重建一个片段(只保留白名单字段,不原样透传插件 JSON)。文本一律
/// 纯文本、去首尾空白、拒绝控制符与尖括号;长度按字符数限制。
fn sanitize_block(slot: &str, block: &Value) -> Option<Value> {
    let ty = block.get("type")?.as_str()?;
    match (slot, ty) {
        ("node.detail", "facts") => {
            let items = block.get("items")?.as_array()?;
            if items.is_empty() || items.len() > MAX_FACTS_PER_BLOCK {
                return None;
            }
            // 逐项校验：一条非法只丢它自己。整块丢弃会让同块里干净的那几行也
            // 一起消失在访客眼前。
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let (Some(label), Some(value)) = (
                    clean_text(item.get("label"), MAX_LABEL_CHARS),
                    clean_text(item.get("value"), MAX_VALUE_CHARS),
                ) else {
                    continue;
                };
                out.push(json!({ "label": label, "value": value }));
            }
            if out.is_empty() {
                return None;
            }
            Some(json!({ "type": "facts", "items": out }))
        }
        ("node.card", "badge") => {
            let text = clean_text(block.get("text"), MAX_BADGE_CHARS)?;
            let tone = match block.get("tone").and_then(Value::as_str).unwrap_or("neutral") {
                "neutral" => "neutral",
                "warn" => "warn",
                "danger" => "danger",
                _ => return None,
            };
            Some(json!({ "type": "badge", "text": text, "tone": tone }))
        }
        _ => None,
    }
}

fn clean_text(value: Option<&Value>, max_chars: usize) -> Option<String> {
    let raw = value?.as_str()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > max_chars {
        return None;
    }
    if trimmed.chars().any(|c| c.is_control() || matches!(c, '<' | '>')) {
        return None;
    }
    Some(trimmed.to_owned())
}

fn cache_get(app: &App, key: &(String, bool, Vec<i64>), now: i64) -> Option<Value> {
    let cache = app.theme_cache.lock().unwrap_or_else(|e| e.into_inner());
    let (stamped, value) = cache.get(key)?;
    (0..CACHE_TTL_MS).contains(&now.saturating_sub(*stamped)).then(|| value.clone())
}

fn cache_put(app: &App, key: (String, bool, Vec<i64>), now: i64, value: &Value) {
    let mut cache = app.theme_cache.lock().unwrap_or_else(|e| e.into_inner());
    if cache.len() >= CACHE_MAX_ENTRIES && !cache.contains_key(&key) {
        cache.clear();
    }
    cache.insert(key, (now, value.clone()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use axum::http::HeaderMap;
    use serde_json::Value;

    use crate::db::{Db, Node};
    use crate::plugin::test_util::compile;
    use crate::App;

    fn test_app() -> Shared {
        let app = Arc::new(App::for_test(Db::open(":memory:").unwrap()));
        app.plugins.write().unwrap().init(&app);
        app
    }

    fn add_node(app: &App, name: &str, public: bool) -> i64 {
        app.db
            .create_node(&Node { name: name.into(), public, ..Default::default() }, &format!("token-{name}"))
            .unwrap()
    }

    fn theme_manifest(plugin_id: &str, slots: &str) -> String {
        format!(
            "plugin_id = \"{plugin_id}\"\nname = \"{plugin_id}\"\nversion = \"1.0.0\"\nabi_version = 2\nsubscribes = []\n\n[theme]\nslots = {slots}\n"
        )
    }

    /// 一个 `render_theme_slot` 返回固定 JSON 的 wasm fixture：写进
    /// host_resp_alloc 的缓冲并返回字节数（与真实插件的 respond 约定一致）。
    fn theme_wat(body: &str) -> Vec<u8> {
        let escaped = body.replace('\\', "\\\\").replace('"', "\\\"");
        let len = body.len();
        wat::parse_str(format!(
            r#"(module
  (import "host" "resp_alloc" (func $alloc (param i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 1024) "{escaped}")
  (func (export "__alloc") (param i32) (result i32) (i32.const 8192))
  (func (export "on_event") (param i32 i32) (result i32) (i32.const 0))
  (func (export "render_theme_slot") (param i32 i32) (result i32)
    (local $ptr i32)
    (local.set $ptr (call $alloc (i32.const {len})))
    (memory.copy (local.get $ptr) (i32.const 1024) (i32.const {len}))
    (i32.const {len})))"#
        ))
        .unwrap()
    }

    fn install_plugin(app: &App, plugin_id: &str, slots: &str, wasm: Vec<u8>) -> i64 {
        let manifest = theme_manifest(plugin_id, slots);
        let row = app.db.create_plugin(plugin_id, plugin_id, "1.0.0", &manifest, &wasm, "").unwrap();
        app.db.set_plugin_enabled(row.id, true).unwrap();
        app.plugins.write().unwrap().enable_plugin(app, row.id).unwrap();
        row.id
    }

    async fn call_blocks(app: &Shared, slot: &str, node: Option<i64>) -> (StatusCode, Value) {
        let resp =
            theme_blocks(State(app.clone()), HeaderMap::new(), Query(ThemeQuery { slot: slot.into(), node }))
                .await;
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
        (status, body)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn theme_blocks_aggregate_plugins_sanitize_and_respect_visibility() {
        let app = test_app();
        let open = add_node(&app, "open", true);
        let hidden = add_node(&app, "hidden", false);
        let body = json!({
            "nodes": {
                open.to_string(): [
                    {"type": "facts", "items": [{"label": " Renew ", "value": "$12 / mo", "secret": "drop"}], "extra": "drop"},
                    {"type": "badge", "text": "30 days left", "tone": "warn", "x": 1},
                    {"type": "notice", "text": "unknown block"}
                ],
                hidden.to_string(): [
                    {"type": "facts", "items": [{"label": "Hidden", "value": "must not leak"}]},
                    {"type": "badge", "text": "hidden badge", "tone": "neutral"}
                ]
            }
        })
        .to_string();
        install_plugin(&app, "com.example.theme", "[\"node.detail\", \"node.card\"]", theme_wat(&body));
        // 第二个插件 trap：一次插件失败不能拖垮整个接口或其他插件。
        let broken = r#"(module
          (memory (export "memory") 1)
          (func (export "__alloc") (param i32) (result i32) (i32.const 8192))
          (func (export "on_event") (param i32 i32) (result i32) (i32.const 0))
          (func (export "render_theme_slot") (param i32 i32) (result i32) unreachable))"#;
        install_plugin(&app, "com.example.broken", "[\"node.detail\", \"node.card\"]", compile(broken));

        let (status, detail) = call_blocks(&app, "node.detail", Some(open)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            detail["blocks"],
            json!([{"type": "facts", "items": [{"label": "Renew", "value": "$12 / mo"}]}]),
            "只保留白名单字段、剥掉未知块与私有字段: {detail}"
        );
        assert!(!detail.to_string().contains("secret"), "插件塞的私有字段不能透传");

        let (status, cards) = call_blocks(&app, "node.card", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            cards["nodes"][open.to_string()],
            json!([{"type": "badge", "text": "30 days left", "tone": "warn"}])
        );
        assert!(cards["nodes"].get(hidden.to_string()).is_none(), "匿名看不到非公开节点");

        let (status, _) = call_blocks(&app, "node.detail", Some(hidden)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(call_blocks(&app, "node.card", Some(open)).await.0, StatusCode::BAD_REQUEST);
        assert_eq!(call_blocks(&app, "node.detail", None).await.0, StatusCode::BAD_REQUEST);
        assert_eq!(call_blocks(&app, "node.unknown", None).await.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn block_sanitizer_rejects_unsafe_or_oversized_content() {
        assert_eq!(
            sanitize_block(
                "node.detail",
                &json!({"type": "facts", "items": [{"label": " a ", "value": " b "}]})
            )
            .unwrap()["items"][0],
            json!({"label": "a", "value": "b"}),
            "文案去首尾空白"
        );
        assert!(sanitize_block(
            "node.detail",
            &json!({"type": "facts", "items": [{"label": "a", "value": "<b>x</b>"}]})
        )
        .is_none());
        assert_eq!(
            sanitize_block(
                "node.detail",
                &json!({"type": "facts", "items": [
                    {"label": "续费", "value": "<b>x</b>"},
                    {"label": "到期", "value": "2026-12-31"},
                ]})
            )
            .unwrap()["items"],
            json!([{"label": "到期", "value": "2026-12-31"}]),
            "一条非法只丢它自己，同块里干净的那行照常留下"
        );
        assert!(sanitize_block(
            "node.detail",
            &json!({"type": "facts", "items": [{"label": "a", "value": "line\nbreak"}]})
        )
        .is_none());
        assert!(sanitize_block("node.detail", &json!({"type": "facts", "items": []})).is_none());
        assert!(
            sanitize_block("node.detail", &json!({"type": "badge", "text": "x"})).is_none(),
            "detail 挂载点不接受 badge"
        );
        assert!(
            sanitize_block("node.card", &json!({"type": "badge", "text": "ok", "tone": "loud"})).is_none()
        );
        assert!(sanitize_block("node.card", &json!({"type": "badge", "text": "ok"})).is_some());
        let long = "x".repeat(MAX_BADGE_CHARS + 1);
        assert!(sanitize_block("node.card", &json!({"type": "badge", "text": long})).is_none());
        let too_many: Vec<Value> =
            (0..MAX_FACTS_PER_BLOCK + 1).map(|i| json!({"label": format!("l{i}"), "value": "v"})).collect();
        assert!(sanitize_block("node.detail", &json!({"type": "facts", "items": too_many})).is_none());
    }
}
