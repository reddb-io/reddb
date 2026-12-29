//! One estimated USD ledger for a single ASK turn. The planner callbacks are
//! synchronous and can share the ledger even when routing falls through to RAG.
use std::cell::Cell;

use crate::api::{RedDBError, RedDBResult};
use crate::json;
use crate::runtime::ai::cost_guard::LimitKind;
use crate::runtime::ai::transport::{AiTransport, AiTransportConfig};
use crate::RedDBRuntime;

const MILLION: u128 = 1_000_000;
const PICOS_PER_USD: u128 = MILLION * MILLION;

pub(super) struct Spend {
    limit: Option<u128>,
    used: Cell<u128>,
    prices: Option<json::Value>,
}

#[derive(Clone, Copy)]
struct Rates {
    // Picodollars per token, i.e. millionths of a USD per million tokens.
    input: u128,
    output: u128,
}

impl Rates {
    fn cost(self, input: u64, output: u64) -> u128 {
        u128::from(input) * self.input + u128::from(output) * self.output
    }
}

impl Spend {
    pub fn new(runtime: &RedDBRuntime, limit: Option<u64>) -> RedDBResult<Self> {
        let prices = match limit {
            Some(_) => runtime.config_string("ai.ask.pricing", ""),
            None => String::new(),
        };
        Self::from_prices(limit, &prices)
    }

    fn from_prices(limit: Option<u64>, prices: &str) -> RedDBResult<Self> {
        let prices = if prices.is_empty() {
            None
        } else {
            Some(json::from_str::<json::Value>(prices).map_err(|_| {
                RedDBError::Query("ASK BUDGET requires valid JSON in ai.ask.pricing".into())
            })?)
        };
        Ok(Self {
            limit: limit.map(|v| u128::from(v) * MILLION),
            used: Cell::new(0),
            prices,
        })
    }

    pub fn used_usd(&self) -> f64 {
        self.used.get() as f64 / PICOS_PER_USD as f64
    }

    pub fn transport(&self, runtime: &RedDBRuntime) -> AiTransport {
        let mut config = AiTransportConfig::from_runtime(runtime);
        if self.limit.is_some() {
            // A transport retry has no independent reservation. Explicit ASK
            // retries and provider failover still go through reserve each time.
            config.retry.max_attempts = 1;
        }
        AiTransport::new(config).for_ask()
    }

    fn rates(&self, provider: &str, model: &str) -> RedDBResult<Rates> {
        let Some(prices) = &self.prices else {
            // Same fallback as estimate_ask_cost_usd and the tenant daily guard.
            return Ok(Rates {
                input: MILLION,
                output: MILLION,
            });
        };
        let key = format!("{provider}/{model}");
        let rate = |field: &str| {
            prices
                .get(&key)
                .and_then(|pair| pair.get(field))
                .and_then(json::Value::as_f64)
                .filter(|v| *v > 0.0 && *v <= 1_000_000.0)
                .map(|v| (v * MILLION as f64).ceil() as u128)
                .ok_or_else(|| {
                    RedDBError::Query(format!(
                        "ASK BUDGET requires a positive {field} rate for {key} in ai.ask.pricing"
                    ))
                })
        };
        Ok(Rates {
            input: rate("input")?,
            output: rate("output")?,
        })
    }

    pub fn exhausted(&self) -> RedDBError {
        super::cost_guard_rejection_to_error(
            LimitKind::QueryBudget,
            format!(
                "ASK BUDGET exhausted after an estimated ${:.9}",
                self.used_usd()
            ),
        )
    }

    /// Hold the full estimate before dispatch. A failed attempt or missing
    /// provider usage keeps its reservation, so retrying cannot reuse it.
    pub fn reserve(
        &self,
        provider: &str,
        model: &str,
        prompt: u32,
        max_output: u32,
    ) -> RedDBResult<Reservation<'_>> {
        if crate::runtime::query_budget::request_cancelled() {
            return Err(RedDBError::Query("ASK cancelled".into()));
        }
        let Some(limit) = self.limit else {
            return Ok(Reservation {
                ledger: self,
                rates: None,
                prompt,
                max_output,
            });
        };
        let rates = self.rates(provider, model)?;
        let remaining = limit.saturating_sub(self.used.get());
        let input = rates.cost(u64::from(prompt), 0);
        let available = remaining.saturating_sub(input) / rates.output;
        if input > remaining || (max_output > 0 && available == 0) {
            return Err(self.exhausted());
        }
        let max_output = available.min(u128::from(max_output)) as u32;
        self.used
            .set(self.used.get() + rates.cost(u64::from(prompt), u64::from(max_output)));
        Ok(Reservation {
            ledger: self,
            rates: Some(rates),
            prompt,
            max_output,
        })
    }
}

pub(super) struct Reservation<'a> {
    ledger: &'a Spend,
    rates: Option<Rates>,
    prompt: u32,
    pub max_output: u32,
}

impl Reservation<'_> {
    pub fn settle(self, input: Option<u64>, output: Option<u64>) -> RedDBResult<()> {
        let Some(rates) = self.rates else {
            return Ok(());
        };
        let held = rates.cost(u64::from(self.prompt), u64::from(self.max_output));
        let actual = rates.cost(
            input.unwrap_or(u64::from(self.prompt)),
            output.unwrap_or(u64::from(self.max_output)),
        );
        let used = self.ledger.used.get() - held + actual;
        self.ledger.used.set(used);
        if self.ledger.limit.is_some_and(|limit| used > limit) {
            return Err(self.ledger.exhausted());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_fit_refunds_only_reported_usage_and_leaves_failed_attempts_charged() {
        let spend = Spend::from_prices(Some(100), "").unwrap();
        let plan = spend.reserve("a", "m", 70, 200).unwrap();
        assert_eq!(plan.max_output, 30);
        plan.settle(Some(20), Some(10)).unwrap();
        let retry = spend.reserve("b", "m", 20, 40).unwrap();
        assert_eq!(retry.max_output, 40);
        // No settle on a transport failure. The next provider sees ten microdollars.
        assert!(spend.reserve("a", "m", 10, 1).is_err());
        let last = spend.reserve("a", "m", 9, 10).unwrap();
        assert_eq!(last.max_output, 1);
        last.settle(None, None).unwrap();
        assert_eq!(spend.used.get(), 100 * MILLION);
        assert!(spend.reserve("a", "m", 1, 0).is_err());
    }

    #[test]
    fn rates_follow_the_actual_model_and_fail_closed_when_missing() {
        let rates = r#"{"p/a":{"input":0.5,"output":2},"p/b":{"input":1,"output":3}}"#;
        let spend = Spend::from_prices(Some(20), rates).unwrap();
        let first = spend.reserve("p", "a", 8, 100).unwrap();
        assert_eq!(first.max_output, 8);
        first.settle(Some(8), Some(2)).unwrap();
        assert!(spend.reserve("other", "a", 1, 1).is_err());
        let second = spend.reserve("p", "b", 3, 100).unwrap();
        assert_eq!(second.max_output, 3);
        second.settle(Some(3), Some(3)).unwrap();
        assert_eq!(spend.used.get(), 20 * MILLION);
        assert!(Spend::from_prices(Some(1), "bad json").is_err());
    }

    #[test]
    fn usage_above_the_estimate_stops_further_dispatch() {
        let spend = Spend::from_prices(Some(100), "").unwrap();
        let call = spend.reserve("a", "m", 10, 90).unwrap();
        assert!(call.settle(Some(95), Some(6)).is_err());
        assert!(spend.reserve("a", "m", 1, 1).is_err());
        let unbounded = Spend::from_prices(None, "").unwrap();
        let call = unbounded.reserve("a", "m", 100, 5000).unwrap();
        assert_eq!(call.max_output, 5000);
        call.settle(None, None).unwrap();
        assert_eq!(unbounded.used_usd(), 0.0);
    }
}
