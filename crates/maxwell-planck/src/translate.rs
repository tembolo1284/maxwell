//! Message-level translation.
//!
//! Stateless conversions from Planck market data messages to
//! Maxwell event payloads. Feed identity and sequencing are
//! applied by the adapter.

use maxwell_core::{
    InstrumentId, MarketEvent, OrderAdded, OrderDeleted, OrderExecuted, OrderId, Price, Quantity,
    Side, TradeId,
};
use planck_wire::MdMessage;

// ============================================================
// Field conversions
// ============================================================

/// Converts a Planck side into a Maxwell side.
///
/// The mapping is written out rather than cast. Maxwell side
/// discriminants are internal values and must not be tied to
/// any wire representation.
#[must_use]
#[inline]
pub const fn translate_side(side: planck_wire::Side) -> Side {
    match side {
        planck_wire::Side::Buy => Side::Buy,
        planck_wire::Side::Sell => Side::Sell,
    }
}

/// Returns the Maxwell instrument for a Planck message.
///
/// Planck symbol identifiers are used as Maxwell instrument
/// identifiers without translation.
#[must_use]
#[inline]
pub const fn instrument_of(message: &MdMessage) -> InstrumentId {
    InstrumentId::new(message.symbol_id() as u32)
}

/// Converts a Planck price in ticks into a Maxwell price.
///
/// The value is carried across unchanged. A Maxwell
/// instrument fed by Planck must therefore express prices in
/// Planck ticks.
#[must_use]
#[inline]
const fn translate_price(ticks: i32) -> Price {
    Price::new(ticks as i64)
}

#[must_use]
#[inline]
const fn translate_quantity(quantity: u32) -> Quantity {
    Quantity::new(quantity as u64)
}

// ============================================================
// Event translation
// ============================================================

/// Converts one Planck message into a Maxwell event payload.
///
/// The result is not validated. The adapter validates every
/// event while constructing its envelope.
#[must_use]
pub const fn translate_event(message: &MdMessage) -> MarketEvent {
    match message {
        MdMessage::AddOrder(add) => MarketEvent::OrderAdded(OrderAdded {
            order_id: OrderId::new(add.order_id),
            price: translate_price(add.price),
            quantity: translate_quantity(add.qty),
            side: translate_side(add.side),
        }),

        MdMessage::Executed(executed) => MarketEvent::OrderExecuted(OrderExecuted {
            order_id: OrderId::new(executed.order_id),
            trade_id: TradeId::new(executed.match_id),
            execution_price: translate_price(executed.price),
            executed_quantity: translate_quantity(executed.qty),
        }),

        MdMessage::Deleted(deleted) => MarketEvent::OrderDeleted(OrderDeleted {
            order_id: OrderId::new(deleted.order_id),
        }),
    }
}

// ============================================================
// Tests
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;
    use planck_wire::{MdAddOrder, MdDeleted, MdExecuted};

    #[test]
    fn sides_map_by_name() {
        assert_eq!(translate_side(planck_wire::Side::Buy), Side::Buy);
        assert_eq!(translate_side(planck_wire::Side::Sell), Side::Sell);
    }

    #[test]
    fn add_order_becomes_order_added() {
        let message = MdMessage::AddOrder(MdAddOrder {
            symbol_id: 7,
            side: planck_wire::Side::Sell,
            order_id: 0x0001_0000_0000_0008,
            price: 10_050,
            qty: 1_000,
            timestamp: 5,
        });

        assert_eq!(
            translate_event(&message),
            MarketEvent::OrderAdded(OrderAdded {
                order_id: OrderId::new(0x0001_0000_0000_0008),
                price: Price::new(10_050),
                quantity: Quantity::new(1_000),
                side: Side::Sell,
            })
        );
        assert_eq!(instrument_of(&message), InstrumentId::new(7));
    }

    #[test]
    fn executed_becomes_order_executed_with_the_match_as_trade() {
        let message = MdMessage::Executed(MdExecuted {
            symbol_id: 7,
            order_id: 8,
            match_id: 100,
            qty: 250,
            price: 10_050,
            timestamp: 5,
        });

        assert_eq!(
            translate_event(&message),
            MarketEvent::OrderExecuted(OrderExecuted {
                order_id: OrderId::new(8),
                trade_id: TradeId::new(100),
                execution_price: Price::new(10_050),
                executed_quantity: Quantity::new(250),
            })
        );
    }

    #[test]
    fn deleted_becomes_order_deleted() {
        let message = MdMessage::Deleted(MdDeleted {
            symbol_id: 7,
            order_id: 8,
            timestamp: 5,
        });

        assert_eq!(
            translate_event(&message),
            MarketEvent::OrderDeleted(OrderDeleted {
                order_id: OrderId::new(8),
            })
        );
    }

    #[test]
    fn extreme_values_survive_widening() {
        let message = MdMessage::AddOrder(MdAddOrder {
            symbol_id: u16::MAX,
            side: planck_wire::Side::Buy,
            order_id: u64::MAX,
            price: i32::MIN,
            qty: u32::MAX,
            timestamp: u64::MAX,
        });

        let MarketEvent::OrderAdded(added) = translate_event(&message) else {
            panic!("expected an added order");
        };

        assert_eq!(added.price.raw(), i64::from(i32::MIN));
        assert_eq!(added.quantity.raw(), u64::from(u32::MAX));
        assert_eq!(added.order_id.raw(), u64::MAX);
        assert_eq!(instrument_of(&message).raw(), u32::from(u16::MAX));
    }
}
