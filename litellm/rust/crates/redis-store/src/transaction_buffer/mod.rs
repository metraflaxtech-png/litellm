//! Producers for the transaction lists drained by the Python companion.

mod keys;
mod types;

pub use keys::Queue;
pub use types::{GatewayCount, RequestErrorCount};
use litellm_redis_client::{RedisClient, commands};
use crate::Error;

pub const MAX_PARKED_ROWS: usize = 100_000;

const PUSH: &str = r#"
if #KEYS == 2 and redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
local size = redis.call('LLEN', KEYS[1])
for i = 2, #ARGV, 1024 do
    size = redis.call('RPUSH', KEYS[1], unpack(ARGV, i, math.min(i + 1023, #ARGV)))
end
if ARGV[1] ~= '' then redis.call('LTRIM', KEYS[1], -tonumber(ARGV[1]), -1) end
if #KEYS == 2 then redis.call('SET', KEYS[2], '1', 'EX', 86400) end
return size
"#;

/// A producer uses the same client, namespace, and circuit breaker as coordination.
#[derive(Clone)]
pub struct TransactionBuffer(RedisClient);

impl TransactionBuffer {
    pub fn new(client: RedisClient) -> Self {
        Self(client)
    }

    pub async fn park(&self, rows: &[String], cap: usize) -> Result<usize, Error> {
        self.push(Queue::SpendLogs, rows, Some(cap), None).await
    }

    pub async fn gateway_counts(&self, rows: &[GatewayCount]) -> Result<(), Error> {
        self.snapshot(Queue::GatewayRequests, rows).await
    }

    pub async fn request_errors(&self, rows: &[RequestErrorCount]) -> Result<(), Error> {
        self.snapshot(Queue::RequestErrors, rows).await
    }

    async fn snapshot<T: serde::Serialize>(&self, queue: Queue, rows: &[T]) -> Result<(), Error> {
        if !rows.is_empty() {
            let entry = serde_json::to_string(rows).map_err(|_| commands::unexpected_reply("invalid transaction snapshot"))?;
            self.push(queue, &[entry], None, None).await?;
        }
        Ok(())
    }

    /// Each destination remembers this delivery independently so a partial flush can replay it.
    pub async fn deliver(&self, queue: Queue, entry: String, delivery: &str) -> Result<(), Error> {
        let cap = matches!(queue, Queue::SpendLogs).then_some(MAX_PARKED_ROWS);
        self.push(queue, &[entry], cap, Some(delivery)).await?;
        Ok(())
    }

    async fn push(&self, queue: Queue, rows: &[String], cap: Option<usize>, delivery: Option<&str>) -> Result<usize, Error> {
        if rows.is_empty() {
            return Ok(0);
        }
        let key = <&str>::from(queue);
        let marker = delivery.map(|id| self.0.sibling_key(key, id).ok_or_else(|| commands::unexpected_reply("cannot address transaction receipt in the queue slot"))).transpose()?;
        let keys: Vec<_> = std::iter::once(key).chain(marker.as_deref()).collect();
        let limit = cap.map(|value| value.to_string()).unwrap_or_default();
        let args: Vec<_> = std::iter::once(limit.as_str()).chain(rows.iter().map(String::as_str)).collect();
        Ok(self.0.send(commands::eval_source(PUSH, &keys, args)).await?)
    }
}
