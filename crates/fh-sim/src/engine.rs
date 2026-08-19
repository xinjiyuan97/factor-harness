use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

use fh_replay::{
    QUALITY_AUCTION, QUALITY_CROSSED_LOCKED, QUALITY_HALTED, QUALITY_INVALID_PRICE,
    QUALITY_OUTSIDE_SESSION, QUALITY_STALE_QUOTE, ReplayEmission, ReplaySession,
};
use fh_types::{ContentHash, TimestampNs};

use crate::model::{
    CancelRequest, FillLiquidity, OrderRequest, OrderResult, OrderSide, OrderStatus, OrderType,
    SimulatedFill, SimulationDiagnostic, SimulationDiagnosticCode, SimulationError,
    SimulationMetrics, SimulationPolicy, SimulationResult, TimeInForce, emission_mid,
    valid_order_id,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TerminalReason {
    Filled,
    Cancelled,
    SessionCancelled,
    SessionExpired,
    Ioc,
}

#[derive(Clone, Debug)]
struct RuntimeOrder {
    request: OrderRequest,
    active_at: TimestampNs,
    session_end: TimestampNs,
    decision_mid: f64,
    cancel_at: Option<TimestampNs>,
    filled_quantity_units: i64,
    terminal: Option<(TerminalReason, TimestampNs)>,
    rejection: Option<String>,
}

impl RuntimeOrder {
    fn remaining(&self) -> i64 {
        self.request.quantity_units - self.filled_quantity_units
    }

    fn can_fill_at(&self, event_time: TimestampNs) -> bool {
        self.rejection.is_none()
            && self.terminal.is_none()
            && event_time >= self.active_at
            && event_time < self.session_end
            && self
                .cancel_at
                .is_none_or(|cancel_at| event_time <= cancel_at)
    }
}

/// Stateless deterministic L1 execution simulator.
#[derive(Clone, Copy, Debug, Default)]
pub struct SimulationEngine;

impl SimulationEngine {
    /// Simulates policy-owned orders against canonical replay emissions.
    ///
    /// Decision prices use only emissions whose replay-derived `available_at` is not later than
    /// the order decision. Venue fills use exchange `event_time` after order-entry latency. At an
    /// identical timestamp a market event wins over a cancel acknowledgement, which is the
    /// conservative tie-breaker.
    ///
    /// # Errors
    ///
    /// Returns an error for policy/replay mismatch, non-canonical emissions, invalid or duplicate
    /// orders/cancels, or exact timestamp/notional arithmetic overflow.
    #[allow(clippy::too_many_lines)]
    pub fn simulate(
        &self,
        policy: &SimulationPolicy,
        replay_configuration_hash: ContentHash,
        emissions: &[ReplayEmission],
        sessions: &[ReplaySession],
        orders: &[OrderRequest],
        cancels: &[CancelRequest],
    ) -> Result<SimulationResult, SimulationError> {
        policy.validate()?;
        if policy.replay_configuration_hash != replay_configuration_hash {
            return Err(SimulationError::ReplayConfigurationMismatch);
        }
        validate_emissions(emissions)?;
        let cancel_times = validate_cancels(policy, orders, cancels)?;
        let mut diagnostics = Vec::new();
        let mut runtime = build_orders(
            policy,
            emissions,
            sessions,
            orders,
            &cancel_times,
            &mut diagnostics,
        )?;
        runtime.sort_by(|left, right| {
            (left.active_at, &left.request.client_order_id)
                .cmp(&(right.active_at, &right.request.client_order_id))
        });
        let mut fills = Vec::new();
        for emission in emissions {
            apply_terminals_before_event(
                policy,
                &mut runtime,
                emission.event_time,
                &mut diagnostics,
            );
            if emission.replay_key.event_kind == 0 && executable_quote(policy, emission) {
                execute_takers(policy, emission, &mut runtime, &mut fills, &mut diagnostics)?;
            } else if emission.replay_key.event_kind == 1 {
                execute_makers(policy, emission, &mut runtime, &mut fills, &mut diagnostics)?;
            }
            apply_terminals_at_event(policy, &mut runtime, emission.event_time, &mut diagnostics);
        }
        finish_orders(policy, &mut runtime, &mut diagnostics);
        attach_adverse_selection(policy, emissions, &mut fills)?;
        fills.sort_by(|left, right| {
            (left.event_time, &left.client_order_id, left.event_hash).cmp(&(
                right.event_time,
                &right.client_order_id,
                right.event_hash,
            ))
        });
        let order_results = runtime.iter().map(order_result).collect::<Vec<_>>();
        let metrics = simulation_metrics(policy, &order_results, &fills);
        Ok(SimulationResult {
            schema_version: "1.0".to_owned(),
            simulation_policy_hash: policy.content_hash()?,
            replay_configuration_hash,
            orders: order_results,
            fills,
            metrics,
            diagnostics,
        })
    }
}

fn validate_emissions(emissions: &[ReplayEmission]) -> Result<(), SimulationError> {
    if emissions
        .windows(2)
        .any(|pair| pair[0].replay_key >= pair[1].replay_key)
    {
        return Err(SimulationError::NonCanonicalReplay);
    }
    Ok(())
}

fn validate_cancels(
    policy: &SimulationPolicy,
    orders: &[OrderRequest],
    cancels: &[CancelRequest],
) -> Result<BTreeMap<String, TimestampNs>, SimulationError> {
    let order_ids = orders
        .iter()
        .map(|order| order.client_order_id.as_str())
        .collect::<BTreeSet<_>>();
    let mut output = BTreeMap::new();
    for cancel in cancels {
        if !order_ids.contains(cancel.client_order_id.as_str()) {
            return Err(SimulationError::UnknownCancelOrder(
                cancel.client_order_id.clone(),
            ));
        }
        let effective = add_ns(cancel.decision_time, policy.cancel_latency_ns)?;
        if output
            .insert(cancel.client_order_id.clone(), effective)
            .is_some()
        {
            return Err(SimulationError::DuplicateCancel(
                cancel.client_order_id.clone(),
            ));
        }
    }
    Ok(output)
}

fn build_orders(
    policy: &SimulationPolicy,
    emissions: &[ReplayEmission],
    sessions: &[ReplaySession],
    orders: &[OrderRequest],
    cancel_times: &BTreeMap<String, TimestampNs>,
    diagnostics: &mut Vec<SimulationDiagnostic>,
) -> Result<Vec<RuntimeOrder>, SimulationError> {
    let mut seen = BTreeSet::new();
    let mut output = Vec::with_capacity(orders.len());
    for order in orders {
        if !valid_order_id(&order.client_order_id) || !seen.insert(order.client_order_id.clone()) {
            return Err(SimulationError::InvalidOrderId(
                order.client_order_id.clone(),
            ));
        }
        if order.instrument_id == 0
            || order.quantity_units <= 0
            || order.quantity_units % policy.lot_size_units != 0
            || matches!(order.order_type, OrderType::Limit { price_units } if price_units <= 0)
        {
            return Err(SimulationError::InvalidOrder(order.client_order_id.clone()));
        }
        let active_at = add_ns(order.decision_time, policy.order_entry_latency_ns)?;
        let decision_state = emissions.iter().rev().find(|emission| {
            emission.instrument_id == order.instrument_id
                && emission.available_at <= order.decision_time
                && executable_quote(policy, emission)
        });
        let session = decision_state.and_then(|emission| {
            sessions.iter().find(|session| {
                session.venue == emission.venue
                    && session.trading_date == emission.trading_date
                    && session.session_id == emission.session_id.unwrap_or_default()
                    && order.decision_time >= session.start
                    && order.decision_time < session.end
            })
        });
        let rejection = match (decision_state, session) {
            (None, _) => Some("no decision-available executable quote".to_owned()),
            (_, None) => Some("decision is outside an order-enabled replay session".to_owned()),
            (_, Some(session)) if !session.orders_allowed || active_at >= session.end => {
                Some("order cannot reach venue before session close".to_owned())
            }
            _ => None,
        };
        if let Some(reason) = &rejection {
            diagnostics.push(sim_diagnostic(
                SimulationDiagnosticCode::OrderRejected,
                &order.client_order_id,
                reason,
            ));
        }
        let session_end = session.map_or(active_at, |value| value.end);
        output.push(RuntimeOrder {
            request: order.clone(),
            active_at,
            session_end,
            decision_mid: decision_state.and_then(emission_mid).unwrap_or_default(),
            cancel_at: cancel_times.get(&order.client_order_id).copied(),
            filled_quantity_units: 0,
            terminal: None,
            rejection,
        });
    }
    Ok(output)
}

fn executable_quote(policy: &SimulationPolicy, emission: &ReplayEmission) -> bool {
    let Some(quote) = emission.state.quote.as_ref() else {
        return false;
    };
    quote.valid
        && !quote.halted
        && emission.features.mid_units.is_some()
        && emission.quality_flags
            & (QUALITY_OUTSIDE_SESSION
                | QUALITY_INVALID_PRICE
                | QUALITY_STALE_QUOTE
                | QUALITY_HALTED
                | QUALITY_AUCTION
                | QUALITY_CROSSED_LOCKED)
            == 0
        && emission
            .event_time
            .unix_nanos()
            .checked_sub(quote.event_time.unix_nanos())
            .is_some_and(|age| age <= policy.stale_quote_ns)
}

fn execute_takers(
    policy: &SimulationPolicy,
    emission: &ReplayEmission,
    orders: &mut [RuntimeOrder],
    fills: &mut Vec<SimulatedFill>,
    diagnostics: &mut Vec<SimulationDiagnostic>,
) -> Result<(), SimulationError> {
    let quote = emission
        .state
        .quote
        .as_ref()
        .ok_or(SimulationError::NonCanonicalReplay)?;
    let mut buy_capacity = participation_quantity(
        quote.ask_quantity_units,
        policy.max_participation_bps,
        policy.lot_size_units,
    );
    let mut sell_capacity = participation_quantity(
        quote.bid_quantity_units,
        policy.max_participation_bps,
        policy.lot_size_units,
    );
    for order in orders {
        if !order.can_fill_at(emission.event_time) {
            continue;
        }
        let (price, capacity) = match order.request.side {
            OrderSide::Buy => (quote.ask_price_units, &mut buy_capacity),
            OrderSide::Sell => (quote.bid_price_units, &mut sell_capacity),
        };
        let marketable = match order.request.order_type {
            OrderType::Market => true,
            OrderType::Limit { price_units } => match order.request.side {
                OrderSide::Buy => price_units >= price,
                OrderSide::Sell => price_units <= price,
            },
        };
        if !marketable {
            continue;
        }
        let attempted = true;
        let quantity = fill_quantity(policy, order.remaining(), *capacity);
        if quantity > 0 {
            push_fill(
                policy,
                order,
                emission,
                price,
                quantity,
                FillLiquidity::Taker,
                fills,
                diagnostics,
            )?;
            *capacity -= quantity;
        }
        if attempted
            && order.request.time_in_force == TimeInForce::ImmediateOrCancel
            && order.terminal.is_none()
        {
            order.terminal = Some((TerminalReason::Ioc, emission.event_time));
            diagnostics.push(sim_diagnostic(
                SimulationDiagnosticCode::IocExpired,
                &order.request.client_order_id,
                "IOC remainder expired after its first executable quote",
            ));
        }
    }
    Ok(())
}

fn execute_makers(
    policy: &SimulationPolicy,
    emission: &ReplayEmission,
    orders: &mut [RuntimeOrder],
    fills: &mut Vec<SimulatedFill>,
    diagnostics: &mut Vec<SimulationDiagnostic>,
) -> Result<(), SimulationError> {
    let Some(signed_trade) = emission.features.signed_trade_volume_units else {
        return Ok(());
    };
    let Some(trade_price) = emission.state.last_trade_price_units else {
        return Ok(());
    };
    let aggressed_side = match signed_trade.cmp(&0) {
        Ordering::Less => Some(OrderSide::Buy),
        Ordering::Greater => Some(OrderSide::Sell),
        Ordering::Equal => None,
    };
    let Some(aggressed_side) = aggressed_side else {
        return Ok(());
    };
    let mut capacity = participation_quantity(
        signed_trade.unsigned_abs().try_into().unwrap_or(i64::MAX),
        policy.max_participation_bps,
        policy.lot_size_units,
    );
    for order in orders {
        if capacity == 0
            || !order.can_fill_at(emission.event_time)
            || order.request.side != aggressed_side
        {
            continue;
        }
        let resting_at = add_ns(order.active_at, policy.minimum_resting_ns)?;
        if emission.event_time < resting_at {
            continue;
        }
        let OrderType::Limit { price_units } = order.request.order_type else {
            continue;
        };
        let touched = match order.request.side {
            OrderSide::Buy => trade_price <= price_units,
            OrderSide::Sell => trade_price >= price_units,
        };
        if !touched {
            continue;
        }
        let quantity = fill_quantity(policy, order.remaining(), capacity);
        if quantity > 0 {
            // Filling at the limit rather than a better trade price is deliberately conservative.
            push_fill(
                policy,
                order,
                emission,
                price_units,
                quantity,
                FillLiquidity::Maker,
                fills,
                diagnostics,
            )?;
            capacity -= quantity;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn push_fill(
    policy: &SimulationPolicy,
    order: &mut RuntimeOrder,
    emission: &ReplayEmission,
    price_units: i64,
    quantity_units: i64,
    liquidity: FillLiquidity,
    fills: &mut Vec<SimulatedFill>,
    diagnostics: &mut Vec<SimulationDiagnostic>,
) -> Result<(), SimulationError> {
    let notional_units = i128::from(price_units)
        .checked_mul(i128::from(quantity_units))
        .ok_or(SimulationError::ArithmeticOverflow)?;
    let fee_units = fee_units(policy, notional_units, liquidity)?;
    let slippage_units = match order.request.side {
        OrderSide::Buy => f64::from_i64(price_units) - order.decision_mid,
        OrderSide::Sell => order.decision_mid - f64::from_i64(price_units),
    };
    order.filled_quantity_units = order
        .filled_quantity_units
        .checked_add(quantity_units)
        .ok_or(SimulationError::ArithmeticOverflow)?;
    fills.push(SimulatedFill {
        client_order_id: order.request.client_order_id.clone(),
        instrument_id: order.request.instrument_id,
        side: order.request.side,
        event_hash: emission.event_hash,
        event_time: emission.event_time,
        price_units,
        quantity_units,
        notional_units,
        liquidity,
        fee_units,
        decision_mid_units: order.decision_mid,
        slippage_units,
        adverse_selection_return: None,
    });
    if order.remaining() == 0 {
        order.terminal = Some((TerminalReason::Filled, emission.event_time));
    } else {
        diagnostics.push(sim_diagnostic(
            SimulationDiagnosticCode::PartialFill,
            &order.request.client_order_id,
            "displayed/traded participation cap produced a partial fill",
        ));
    }
    Ok(())
}

fn apply_terminals_before_event(
    policy: &SimulationPolicy,
    orders: &mut [RuntimeOrder],
    event_time: TimestampNs,
    diagnostics: &mut Vec<SimulationDiagnostic>,
) {
    for order in orders {
        if order.rejection.is_some() || order.terminal.is_some() {
            continue;
        }
        if order.session_end < event_time {
            terminal_at_session_end(policy, order, diagnostics);
        } else if order
            .cancel_at
            .is_some_and(|cancel_at| cancel_at < event_time)
        {
            terminal_at_cancel(order, diagnostics);
        }
    }
}

fn apply_terminals_at_event(
    policy: &SimulationPolicy,
    orders: &mut [RuntimeOrder],
    event_time: TimestampNs,
    diagnostics: &mut Vec<SimulationDiagnostic>,
) {
    for order in orders {
        if order.rejection.is_some() || order.terminal.is_some() {
            continue;
        }
        if order.session_end == event_time {
            terminal_at_session_end(policy, order, diagnostics);
        } else if order.cancel_at == Some(event_time) {
            terminal_at_cancel(order, diagnostics);
        }
    }
}

fn terminal_at_cancel(order: &mut RuntimeOrder, diagnostics: &mut Vec<SimulationDiagnostic>) {
    let cancel_at = order.cancel_at.unwrap_or(order.active_at);
    order.terminal = Some((TerminalReason::Cancelled, cancel_at));
    diagnostics.push(sim_diagnostic(
        SimulationDiagnosticCode::Cancelled,
        &order.request.client_order_id,
        "cancel became effective after configured latency",
    ));
}

fn terminal_at_session_end(
    policy: &SimulationPolicy,
    order: &mut RuntimeOrder,
    diagnostics: &mut Vec<SimulationDiagnostic>,
) {
    order.terminal = Some((
        if policy.cancel_at_session_end {
            TerminalReason::SessionCancelled
        } else {
            TerminalReason::SessionExpired
        },
        order.session_end,
    ));
    diagnostics.push(sim_diagnostic(
        SimulationDiagnosticCode::SessionEndCancelled,
        &order.request.client_order_id,
        if policy.cancel_at_session_end {
            "open remainder cancelled at the half-open session end"
        } else {
            "open remainder expired at the half-open session end"
        },
    ));
}

fn finish_orders(
    policy: &SimulationPolicy,
    orders: &mut [RuntimeOrder],
    diagnostics: &mut Vec<SimulationDiagnostic>,
) {
    for order in orders {
        if order.rejection.is_some() || order.terminal.is_some() {
            continue;
        }
        if order
            .cancel_at
            .is_some_and(|cancel_at| cancel_at <= order.session_end)
        {
            terminal_at_cancel(order, diagnostics);
        } else {
            terminal_at_session_end(policy, order, diagnostics);
        }
    }
}

fn attach_adverse_selection(
    policy: &SimulationPolicy,
    emissions: &[ReplayEmission],
    fills: &mut [SimulatedFill],
) -> Result<(), SimulationError> {
    for fill in fills {
        let horizon = add_ns(fill.event_time, policy.adverse_selection_horizon_ns)?;
        let future_mid = emissions.iter().find(|emission| {
            emission.instrument_id == fill.instrument_id
                && emission.event_time >= horizon
                && executable_quote(policy, emission)
        });
        fill.adverse_selection_return = future_mid.and_then(emission_mid).map(|mid| {
            let price = f64::from_i64(fill.price_units);
            match fill.side {
                OrderSide::Buy => (price - mid) / price,
                OrderSide::Sell => (mid - price) / price,
            }
        });
    }
    Ok(())
}

fn order_result(order: &RuntimeOrder) -> OrderResult {
    let (status, terminal_at) = if order.rejection.is_some() {
        (OrderStatus::Rejected, order.active_at)
    } else if let Some((reason, at)) = order.terminal {
        let status = if order.filled_quantity_units > 0 && reason != TerminalReason::Filled {
            OrderStatus::PartiallyFilled
        } else {
            match reason {
                TerminalReason::Filled => OrderStatus::Filled,
                TerminalReason::Cancelled | TerminalReason::SessionCancelled => {
                    OrderStatus::Cancelled
                }
                TerminalReason::SessionExpired | TerminalReason::Ioc => OrderStatus::Expired,
            }
        };
        (status, at)
    } else if order.filled_quantity_units > 0 {
        (OrderStatus::PartiallyFilled, order.session_end)
    } else {
        (OrderStatus::Unfilled, order.session_end)
    };
    OrderResult {
        client_order_id: order.request.client_order_id.clone(),
        instrument_id: order.request.instrument_id,
        status,
        requested_quantity_units: order.request.quantity_units,
        filled_quantity_units: order.filled_quantity_units,
        remaining_quantity_units: order.remaining(),
        active_at: order.active_at,
        terminal_at,
        rejection_reason: order.rejection.clone(),
    }
}

fn simulation_metrics(
    policy: &SimulationPolicy,
    orders: &[OrderResult],
    fills: &[SimulatedFill],
) -> SimulationMetrics {
    let submitted_quantity_units = orders
        .iter()
        .filter(|order| order.status != OrderStatus::Rejected)
        .map(|order| i128::from(order.requested_quantity_units))
        .sum::<i128>();
    let filled_quantity_units = fills
        .iter()
        .map(|fill| i128::from(fill.quantity_units))
        .sum::<i128>();
    let gross_notional_units = fills.iter().map(|fill| fill.notional_units).sum::<i128>();
    let total_fee_units = fills.iter().map(|fill| fill.fee_units).sum::<i128>();
    let slippage_numerator = fills
        .iter()
        .map(|fill| fill.slippage_units * f64::from_i64(fill.quantity_units))
        .sum::<f64>();
    let slippage_denominator = fills
        .iter()
        .map(|fill| fill.decision_mid_units * f64::from_i64(fill.quantity_units))
        .sum::<f64>();
    let adverse = fills
        .iter()
        .filter_map(|fill| {
            fill.adverse_selection_return
                .map(|value| (value, fill.notional_units))
        })
        .collect::<Vec<_>>();
    let adverse_weight = adverse.iter().map(|(_, weight)| *weight).sum::<i128>();
    SimulationMetrics {
        submitted_orders: u64::try_from(orders.len()).unwrap_or(u64::MAX),
        filled_orders: u64::try_from(
            orders
                .iter()
                .filter(|order| order.filled_quantity_units > 0)
                .count(),
        )
        .unwrap_or(u64::MAX),
        submitted_quantity_units,
        filled_quantity_units,
        gross_notional_units,
        total_fee_units,
        fill_ratio: ratio_i128(filled_quantity_units, submitted_quantity_units).unwrap_or(0.0),
        turnover: ratio_i128(gross_notional_units, policy.capital_base_notional_units)
            .unwrap_or(0.0),
        fee_rate: ratio_i128(total_fee_units, gross_notional_units),
        mean_slippage_bps: (slippage_denominator > 0.0)
            .then_some(slippage_numerator / slippage_denominator * 10_000.0),
        adverse_selection_bps: (adverse_weight > 0).then(|| {
            adverse
                .iter()
                .map(|(value, weight)| *value * f64::from_i128(*weight))
                .sum::<f64>()
                / f64::from_i128(adverse_weight)
                * 10_000.0
        }),
        capacity_notional_units: gross_notional_units,
    }
}

fn fill_quantity(policy: &SimulationPolicy, remaining: i64, capacity: i64) -> i64 {
    if policy.allow_partial_fills {
        remaining.min(capacity)
    } else if capacity >= remaining {
        remaining
    } else {
        0
    }
}

fn participation_quantity(quantity: i64, bps: u16, lot_size: i64) -> i64 {
    let participated = i128::from(quantity)
        .saturating_mul(i128::from(bps))
        .checked_div(10_000)
        .unwrap_or_default();
    let bounded = i64::try_from(participated).unwrap_or(i64::MAX);
    bounded - bounded.rem_euclid(lot_size)
}

fn fee_units(
    policy: &SimulationPolicy,
    notional: i128,
    liquidity: FillLiquidity,
) -> Result<i128, SimulationError> {
    let numerator = match liquidity {
        FillLiquidity::Maker => policy.fee_schedule.maker_numerator,
        FillLiquidity::Taker => policy.fee_schedule.taker_numerator,
    };
    let scaled = notional
        .checked_mul(i128::from(numerator))
        .ok_or(SimulationError::ArithmeticOverflow)?;
    let denominator = i128::from(policy.fee_schedule.denominator);
    let fee = if scaled > 0 {
        scaled
            .checked_add(denominator - 1)
            .ok_or(SimulationError::ArithmeticOverflow)?
            / denominator
    } else {
        scaled / denominator
    };
    Ok(if fee > 0 {
        fee.max(i128::from(policy.fee_schedule.minimum_fee_units))
    } else {
        fee
    })
}

fn add_ns(timestamp: TimestampNs, nanos: i64) -> Result<TimestampNs, SimulationError> {
    timestamp
        .unix_nanos()
        .checked_add(nanos)
        .map(TimestampNs::from_unix_nanos)
        .ok_or(SimulationError::TimestampOverflow)
}

fn sim_diagnostic(
    code: SimulationDiagnosticCode,
    client_order_id: &str,
    detail: &str,
) -> SimulationDiagnostic {
    SimulationDiagnostic {
        code,
        client_order_id: client_order_id.to_owned(),
        detail: detail.to_owned(),
    }
}

fn ratio_i128(numerator: i128, denominator: i128) -> Option<f64> {
    (denominator != 0).then(|| f64::from_i128(numerator) / f64::from_i128(denominator))
}

trait ExactToF64 {
    fn from_i64(value: i64) -> f64;
    fn from_i128(value: i128) -> f64;
}

impl ExactToF64 for f64 {
    #[allow(clippy::cast_precision_loss)]
    fn from_i64(value: i64) -> Self {
        value as Self
    }

    #[allow(clippy::cast_precision_loss)]
    fn from_i128(value: i128) -> Self {
        value as Self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fh_ir::LateDataPolicy;
    use fh_replay::{
        AggressorSide, DuplicatePolicy, GapPolicy, MarketEvent, OutsideSessionPolicy,
        QuoteCondition, QuoteEvent, ReplayEngine, ReplayEvent, ReplayPolicy, SessionPhase,
        TradeEvent, TradeType,
    };

    const BASE: i64 = 1_700_000_000_000_000_000;

    fn ts(offset: i64) -> TimestampNs {
        TimestampNs::from_unix_nanos(BASE + offset)
    }

    fn session() -> ReplaySession {
        ReplaySession {
            venue: "XTEST".to_owned(),
            trading_date: 20_000,
            session_id: 1,
            phase: SessionPhase::Continuous,
            start: ts(0),
            end: ts(200),
            orders_allowed: true,
            trades_expected: true,
        }
    }

    fn replay_policy() -> ReplayPolicy {
        ReplayPolicy {
            schema_version: "1.0".to_owned(),
            late_data_policy: LateDataPolicy::Reject,
            watermark_ns: None,
            duplicate_policy: DuplicatePolicy::Reject,
            gap_policy: GapPolicy::Reject,
            outside_session_policy: OutsideSessionPolicy::Reject,
            feed_latency_ns: 0,
            decision_latency_ns: 0,
            stale_quote_ns: 100,
            reset_on_session: true,
            windows: BTreeMap::new(),
        }
    }

    fn base_event(offset: i64, sequence: u64, event: MarketEvent) -> ReplayEvent {
        ReplayEvent {
            event_time: ts(offset),
            receive_time: Some(ts(offset)),
            available_at: ts(offset),
            trading_date: 20_000,
            venue: "XTEST".to_owned(),
            instrument_id: 1,
            channel_id: Some(1),
            sequence: Some(sequence),
            source_id: "fixture".to_owned(),
            source_record_id: Some(format!("event-{sequence}")),
            quality_flags: 0,
            event,
        }
    }

    fn quote(
        offset: i64,
        sequence: u64,
        bid: i64,
        bid_quantity: i64,
        ask: i64,
        ask_quantity: i64,
    ) -> ReplayEvent {
        base_event(
            offset,
            sequence,
            MarketEvent::Quote(QuoteEvent {
                bid_price_units: Some(bid),
                bid_quantity_units: Some(bid_quantity),
                ask_price_units: Some(ask),
                ask_quantity_units: Some(ask_quantity),
                quote_condition: QuoteCondition::Normal,
            }),
        )
    }

    fn trade(
        offset: i64,
        sequence: u64,
        price: i64,
        quantity: i64,
        side: AggressorSide,
    ) -> ReplayEvent {
        base_event(
            offset,
            sequence,
            MarketEvent::Trade(TradeEvent {
                trade_id: Some(format!("trade-{sequence}")),
                price_units: price,
                quantity_units: quantity,
                aggressor_side: side,
                trade_type: TradeType::Regular,
                is_cancelled: false,
            }),
        )
    }

    fn replay(events: Vec<ReplayEvent>) -> (ContentHash, Vec<ReplayEmission>) {
        let mut engine = ReplayEngine::new(replay_policy(), vec![session()]).unwrap();
        let mut emissions = Vec::new();
        for event in events {
            emissions.extend(engine.ingest(event).unwrap().emissions);
        }
        emissions.extend(engine.finish().unwrap().emissions);
        let hash = engine.checkpoint().unwrap().configuration_hash;
        (hash, emissions)
    }

    fn policy(replay_configuration_hash: ContentHash) -> SimulationPolicy {
        SimulationPolicy {
            schema_version: "1.0".to_owned(),
            replay_configuration_hash,
            order_entry_latency_ns: 5,
            cancel_latency_ns: 2,
            minimum_resting_ns: 3,
            stale_quote_ns: 100,
            fee_schedule: crate::FeeSchedule {
                maker_numerator: -1,
                taker_numerator: 1,
                denominator: 1_000,
                minimum_fee_units: 0,
            },
            fill_model: crate::FillModel::TouchConservative,
            max_participation_bps: 5_000,
            allow_partial_fills: true,
            cancel_at_session_end: true,
            lot_size_units: 1,
            adverse_selection_horizon_ns: 5,
            capital_base_notional_units: 10_000,
        }
    }

    fn market_order() -> OrderRequest {
        OrderRequest {
            client_order_id: "market-buy".to_owned(),
            instrument_id: 1,
            decision_time: ts(10),
            side: OrderSide::Buy,
            order_type: OrderType::Market,
            quantity_units: 50,
            time_in_force: TimeInForce::Day,
        }
    }

    #[test]
    fn latency_partial_fills_fees_slippage_capacity_and_adverse_selection_are_exact() {
        let (configuration, emissions) = replay(vec![
            quote(1, 1, 100, 100, 102, 50),
            quote(15, 2, 101, 100, 103, 20),
            quote(20, 3, 102, 100, 104, 80),
            quote(25, 4, 103, 100, 105, 20),
        ]);
        let base_policy = policy(configuration);
        let result = SimulationEngine
            .simulate(
                &base_policy,
                configuration,
                &emissions,
                &[session()],
                &[market_order()],
                &[],
            )
            .unwrap();
        assert_eq!(result.orders[0].status, OrderStatus::Filled);
        assert_eq!(result.fills.len(), 2);
        assert_eq!(result.fills[0].quantity_units, 10);
        assert_eq!(result.fills[0].price_units, 103);
        assert_eq!(result.fills[1].quantity_units, 40);
        assert_eq!(result.fills[1].price_units, 104);
        assert_eq!(result.metrics.gross_notional_units, 5_190);
        assert_eq!(result.metrics.total_fee_units, 7);
        assert!((result.metrics.fill_ratio - 1.0).abs() < f64::EPSILON);
        assert!((result.metrics.turnover - 0.519).abs() < f64::EPSILON);
        assert_eq!(result.metrics.capacity_notional_units, 5_190);
        assert_eq!(result.metrics.adverse_selection_bps, Some(0.0));
        assert!(result.metrics.mean_slippage_bps.unwrap() > 0.0);

        let mut slower = base_policy;
        slower.order_entry_latency_ns = 10;
        let slower_result = SimulationEngine
            .simulate(
                &slower,
                configuration,
                &emissions,
                &[session()],
                &[market_order()],
                &[],
            )
            .unwrap();
        assert_eq!(slower_result.fills[0].event_time, ts(20));
        assert_eq!(slower_result.metrics.gross_notional_units, 5_210);
        assert!(
            slower_result.metrics.mean_slippage_bps.unwrap()
                > result.metrics.mean_slippage_bps.unwrap()
        );
    }

    #[test]
    fn resting_limit_uses_trade_liquidity_and_market_wins_cancel_tie() {
        let (configuration, emissions) = replay(vec![
            quote(1, 1, 100, 100, 102, 100),
            trade(4, 2, 100, 20, AggressorSide::Sell),
            trade(6, 3, 100, 20, AggressorSide::Sell),
            trade(8, 4, 100, 20, AggressorSide::Sell),
        ]);
        let mut sim_policy = policy(configuration);
        sim_policy.order_entry_latency_ns = 0;
        let order = OrderRequest {
            client_order_id: "resting-buy".to_owned(),
            instrument_id: 1,
            decision_time: ts(2),
            side: OrderSide::Buy,
            order_type: OrderType::Limit { price_units: 100 },
            quantity_units: 20,
            time_in_force: TimeInForce::Day,
        };
        let cancel = CancelRequest {
            client_order_id: order.client_order_id.clone(),
            decision_time: ts(6),
        };
        let result = SimulationEngine
            .simulate(
                &sim_policy,
                configuration,
                &emissions,
                &[session()],
                &[order],
                &[cancel],
            )
            .unwrap();
        assert_eq!(result.orders[0].status, OrderStatus::Filled);
        assert_eq!(result.fills.len(), 2);
        assert_eq!(result.fills[0].event_time, ts(6));
        assert_eq!(result.fills[1].event_time, ts(8));
        assert!(
            result
                .fills
                .iter()
                .all(|fill| fill.liquidity == FillLiquidity::Maker)
        );
        assert_eq!(result.metrics.total_fee_units, -2);
    }

    #[test]
    fn ioc_and_session_end_make_unfilled_remainders_observable() {
        let (configuration, emissions) = replay(vec![
            quote(1, 1, 100, 100, 102, 100),
            quote(15, 2, 100, 100, 102, 20),
        ]);
        let sim_policy = policy(configuration);
        let mut ioc = market_order();
        ioc.time_in_force = TimeInForce::ImmediateOrCancel;
        let away = OrderRequest {
            client_order_id: "away-limit".to_owned(),
            instrument_id: 1,
            decision_time: ts(10),
            side: OrderSide::Buy,
            order_type: OrderType::Limit { price_units: 90 },
            quantity_units: 10,
            time_in_force: TimeInForce::Day,
        };
        let result = SimulationEngine
            .simulate(
                &sim_policy,
                configuration,
                &emissions,
                &[session()],
                &[ioc, away],
                &[],
            )
            .unwrap();
        let ioc = result
            .orders
            .iter()
            .find(|order| order.client_order_id == "market-buy")
            .unwrap();
        let away = result
            .orders
            .iter()
            .find(|order| order.client_order_id == "away-limit")
            .unwrap();
        assert_eq!(ioc.status, OrderStatus::PartiallyFilled);
        assert_eq!(ioc.filled_quantity_units, 10);
        assert_eq!(away.status, OrderStatus::Cancelled);
        assert_eq!(away.terminal_at, ts(200));
        assert!(result.diagnostics.iter().any(|diagnostic| {
            diagnostic.code == SimulationDiagnosticCode::SessionEndCancelled
                && diagnostic.client_order_id == "away-limit"
        }));
    }

    #[test]
    fn policy_binding_order_validation_and_replay_order_are_hard_failures() {
        let (configuration, mut emissions) = replay(vec![
            quote(1, 1, 100, 100, 102, 100),
            quote(15, 2, 100, 100, 102, 100),
        ]);
        let sim_policy = policy(configuration);
        assert!(matches!(
            SimulationEngine.simulate(
                &sim_policy,
                ContentHash::digest(b"wrong"),
                &emissions,
                &[session()],
                &[market_order()],
                &[]
            ),
            Err(SimulationError::ReplayConfigurationMismatch)
        ));
        emissions.reverse();
        assert!(matches!(
            SimulationEngine.simulate(
                &sim_policy,
                configuration,
                &emissions,
                &[session()],
                &[market_order()],
                &[]
            ),
            Err(SimulationError::NonCanonicalReplay)
        ));
    }
}
