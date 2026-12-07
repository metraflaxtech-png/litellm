//! Legacy Messages charges for the Python spend writer's balance and daily transaction lists.

use std::collections::BTreeMap;
use litellm_config::Config;
use litellm_redis_store::transaction_buffer::{TransactionBuffer, Queue};
use litellm_spend_log_writer::QueuedSpendLog;
use serde_json::{Value, json};

/// The accounting configuration shared by admission and the background writer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct BufferMode {
    pub ledger: bool,
    pub keep_logs: bool,
}

impl BufferMode {
    pub fn read(config: &Config) -> Option<Self> {
        let settings = &config.general_settings.additional_fields;
        crate::redis::use_transaction_buffer(config).then(|| Self {
            ledger: settings.get("use_spend_logs_ledger").and_then(|v| v.as_bool()) != Some(false),
            keep_logs: settings.get("disable_spend_logs").and_then(|v| v.as_bool()) != Some(true),
        })
    }
}

pub(super) async fn deliver(
    buffer: &TransactionBuffer,
    entry: &QueuedSpendLog,
    keep_logs: bool,
) -> Result<(), litellm_redis_store::Error> {
    let invalid = || litellm_redis_client::commands::unexpected_reply("legacy spend entry missing its accounting fields");
    let row = entry.row().ok_or_else(invalid)?;
    let charge = entry.charge().ok_or_else(invalid)?;
    let delivery = charge.delivery_id.as_deref().ok_or_else(invalid)?;
    let metadata = charge.payload.get("metadata").ok_or_else(invalid)?;
    let entities = &metadata["accounting_entities"];
    let spend = row.spend.unwrap_or_default();
    let mut balances = BTreeMap::<&str, BTreeMap<String, f64>>::new();
    for (field, name) in [
        ("key_list_transactions","api_key"),("user_list_transactions","user"),
        ("end_user_list_transactions","end_user"),("team_list_transactions","team_id"),
        ("org_list_transactions","organization_id"),("project_list_transactions","project_id")
    ] {
        if let Some(id) = entities[name].as_str() {
            balances.entry(field).or_default().insert(id.to_owned(), spend);
        }
    }
    if let Some(user) = entities["user"].as_str() {
        if let Some(team) = entities["team_id"].as_str() {
            balances.entry("team_member_list_transactions").or_default().insert(format!("team_id::{team}::user_id::{user}"),spend);
        }
        if let Some(org) = entities["organization_id"].as_str() {
            balances.entry("org_member_list_transactions").or_default().insert(format!("organization_id::{}::user_id::{}", litellm_python_compat::urllib::quote(org, ""), litellm_python_compat::urllib::quote(user, "")),spend);
        }
    }
    let tags: Vec<String> = serde_json::from_str(&row.request_tags).map_err(|_| invalid())?;
    for tag in tags.iter().filter(|tag| !tag.is_empty()) {
        *balances.entry("tag_list_transactions").or_default().entry(tag.clone()).or_default() += spend;
    }
    if !balances.is_empty() {
        buffer.deliver(Queue::Balances, json!(balances).to_string(), delivery).await?;
    }
    let date = row.start_time.split('T').next().unwrap_or_default();
    let successful = row.status == litellm_spend_log_row::SpendLogStatus::Success;
    let duration = row.request_duration_ms.filter(|ms| successful && *ms >= 0);
    let usage = &metadata["usage_object"];
    let daily = json!({
        "date":date, "api_key":row.api_key, "model":row.model, "model_group":row.model_group,
        "mcp_namespaced_tool_name":row.mcp_namespaced_tool_name, "custom_llm_provider":row.custom_llm_provider, "endpoint":null,
        "prompt_tokens":row.prompt_tokens, "completion_tokens":row.completion_tokens, "spend":spend,
        "api_requests":1,"successful_requests":i32::from(successful),"failed_requests":i32::from(!successful),
        "cache_read_input_tokens":usage["cache_read_input_tokens"].as_i64().filter(|tokens| *tokens != 0).or(usage["prompt_tokens_details"]["cached_tokens"].as_i64()).unwrap_or_default(),
        "cache_creation_input_tokens":usage["cache_creation_input_tokens"].as_i64().filter(|tokens| *tokens != 0).or(usage["prompt_tokens_details"]["cache_write_tokens"].as_i64()).or(usage["prompt_tokens_details"]["cache_creation_tokens"].as_i64()).unwrap_or_default(),
        "total_response_time_ms":duration.unwrap_or_default(), "timed_requests":i32::from(duration.is_some())
    });
    let suffix = format!("{date}_{}_{}_{}_",row.api_key,row.model,row.custom_llm_provider);
    for (queue, field, id) in [
        (Queue::DailyUser, "user_id", Some(row.user.as_str())),
        (Queue::DailyTeam,"team_id",Some(row.team_id.as_str())),
        (Queue::DailyOrg,"organization_id",entities["organization_id"].as_str()),
        (Queue::DailyEndUser,"end_user_id",Some(row.end_user.as_str()).filter(|id| !id.is_empty())),
    ] {
        if let Some(id) = id {
            let mut value = daily.clone();
            value[field] = Value::from(id);
            let key = if matches!(queue,Queue::DailyTeam) {
                value["user_id"] = Value::from(row.user.as_str());
                value["ai_tool"] = json!(row.ai_tool);
                litellm_python_compat::json::dumps(&litellm_python_compat::json::from_json(json!([id,date,row.api_key,row.model,row.custom_llm_provider,row.mcp_namespaced_tool_name,"",row.user,row.ai_tool])) )?
            } else { format!("{id}_{suffix}") };
            buffer.deliver(queue, json!({key:value}).to_string(), delivery).await?;
        }
    }
    let daily_tags: BTreeMap<_,_> = tags.iter().map(|tag| {
        let mut value = daily.clone();
        value["tag"] = Value::from(tag.as_str());
        value["request_id"] = Value::from(row.request_id.as_str());
        (format!("{tag}_{suffix}"),value)
    }).collect();
    if !daily_tags.is_empty() {
        buffer.deliver(Queue::DailyTag,json!(daily_tags).to_string(),delivery).await?;
    }
    if keep_logs {
        buffer.deliver(Queue::SpendLogs,json!(row).to_string(),delivery).await?;
    }
    Ok(())
}
