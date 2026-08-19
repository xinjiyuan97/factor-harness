//! Deterministic, policy-bound L1 execution simulation.

mod engine;
mod model;

pub use engine::SimulationEngine;
pub use model::{
    CancelRequest, FeeSchedule, FillLiquidity, FillModel, OrderRequest, OrderResult, OrderSide,
    OrderStatus, OrderType, SimulatedFill, SimulationDiagnostic, SimulationDiagnosticCode,
    SimulationError, SimulationMetrics, SimulationPolicy, SimulationResult, TimeInForce,
};
