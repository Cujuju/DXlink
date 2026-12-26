//! Typed market event definitions for the FEED service.

mod book;
mod decode;
mod market;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_all_types;

use std::fmt;
use std::str::FromStr;

use crate::feed::FeedEvent;

pub use book::{AnalyticOrder, OptionSale, Order, SpreadOrder, TimeAndSale};
pub use decode::{EventDecodeError, ParseEventTypeError};
pub use market::{
    Candle, Configuration, Greeks, Message, Profile, Quote, Series, Summary, TheoPrice, Trade,
    TradeETH, Underlying,
};

/// Indexed event snapshot flag bits carried in `event_flags`.
pub mod event_flags {
    /// Transaction pending; more events follow in the same atomic update.
    pub const TX_PENDING: i64 = 1;
    /// Event removes an existing indexed entry.
    pub const REMOVE: i64 = 2;
    /// First event in a snapshot sequence.
    pub const SNAPSHOT_BEGIN: i64 = 4;
    /// Last event in a complete snapshot sequence.
    pub const SNAPSHOT_END: i64 = 8;
    /// Snapshot truncated by the server.
    pub const SNAPSHOT_SNIP: i64 = 16;
    /// Snapshot mode indicator.
    pub const SNAPSHOT_MODE: i64 = 64;
}

/// Supported dxLink FEED market event types.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EventType {
    /// Best bid/ask quote.
    Quote,
    /// Security profile metadata.
    Profile,
    /// Option greeks snapshot.
    Greeks,
    /// Trading session summary.
    Summary,
    /// OHLCV candle bar.
    Candle,
    /// Theoretical option price.
    TheoPrice,
    /// Underlying volatility and volume metrics.
    Underlying,
    /// Configuration event.
    Configuration,
    /// Option trade tape event.
    OptionSale,
    /// Option expiration series analytics.
    Series,
    /// Continuous trade tape event.
    TimeAndSale,
    /// Regular trading hours trade.
    Trade,
    /// Extended trading hours trade.
    TradeETH,
    /// Market depth order.
    Order,
    /// Market depth spread order.
    SpreadOrder,
    /// Market depth analytic order.
    AnalyticOrder,
    /// Generic message event.
    Message,
}

impl EventType {
    /// All 17 protocol event types.
    pub const ALL: [Self; 17] = [
        Self::Quote,
        Self::Profile,
        Self::Greeks,
        Self::Summary,
        Self::Candle,
        Self::TheoPrice,
        Self::Underlying,
        Self::Configuration,
        Self::OptionSale,
        Self::Series,
        Self::TimeAndSale,
        Self::Trade,
        Self::TradeETH,
        Self::Order,
        Self::SpreadOrder,
        Self::AnalyticOrder,
        Self::Message,
    ];

    /// Wire name of this event type.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Quote => "Quote",
            Self::Profile => "Profile",
            Self::Greeks => "Greeks",
            Self::Summary => "Summary",
            Self::Candle => "Candle",
            Self::TheoPrice => "TheoPrice",
            Self::Underlying => "Underlying",
            Self::Configuration => "Configuration",
            Self::OptionSale => "OptionSale",
            Self::Series => "Series",
            Self::TimeAndSale => "TimeAndSale",
            Self::Trade => "Trade",
            Self::TradeETH => "TradeETH",
            Self::Order => "Order",
            Self::SpreadOrder => "SpreadOrder",
            Self::AnalyticOrder => "AnalyticOrder",
            Self::Message => "Message",
        }
    }

    /// Wire field names to request for this event type.
    pub const fn fields(&self) -> &'static [&'static str] {
        match self {
            Self::Quote => Quote::FIELDS,
            Self::Profile => Profile::FIELDS,
            Self::Greeks => Greeks::FIELDS,
            Self::Summary => Summary::FIELDS,
            Self::Candle => Candle::FIELDS,
            Self::TheoPrice => TheoPrice::FIELDS,
            Self::Underlying => Underlying::FIELDS,
            Self::Configuration => Configuration::FIELDS,
            Self::OptionSale => OptionSale::FIELDS,
            Self::Series => Series::FIELDS,
            Self::TimeAndSale => TimeAndSale::FIELDS,
            Self::Trade => Trade::FIELDS,
            Self::TradeETH => TradeETH::FIELDS,
            Self::Order => Order::FIELDS,
            Self::SpreadOrder => SpreadOrder::FIELDS,
            Self::AnalyticOrder => AnalyticOrder::FIELDS,
            Self::Message => Message::FIELDS,
        }
    }
}

impl fmt::Display for EventType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EventType {
    type Err = ParseEventTypeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Quote" => Ok(Self::Quote),
            "Profile" => Ok(Self::Profile),
            "Greeks" => Ok(Self::Greeks),
            "Summary" => Ok(Self::Summary),
            "Candle" => Ok(Self::Candle),
            "TheoPrice" => Ok(Self::TheoPrice),
            "Underlying" => Ok(Self::Underlying),
            "Configuration" => Ok(Self::Configuration),
            "OptionSale" => Ok(Self::OptionSale),
            "Series" => Ok(Self::Series),
            "TimeAndSale" => Ok(Self::TimeAndSale),
            "Trade" => Ok(Self::Trade),
            "TradeETH" => Ok(Self::TradeETH),
            "Order" => Ok(Self::Order),
            "SpreadOrder" => Ok(Self::SpreadOrder),
            "AnalyticOrder" => Ok(Self::AnalyticOrder),
            "Message" => Ok(Self::Message),
            other => Err(ParseEventTypeError(other.to_owned())),
        }
    }
}

/// Decoded typed market event.
#[derive(Clone, Debug, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum MarketEvent {
    /// Quote event.
    Quote(Quote),
    /// Profile event.
    Profile(Profile),
    /// Greeks event.
    Greeks(Greeks),
    /// Summary event.
    Summary(Summary),
    /// Candle event.
    Candle(Candle),
    /// Theoretical price event.
    TheoPrice(TheoPrice),
    /// Underlying event.
    Underlying(Underlying),
    /// Configuration event.
    Configuration(Configuration),
    /// Option sale event.
    OptionSale(OptionSale),
    /// Option series event.
    Series(Series),
    /// Time and sale event.
    TimeAndSale(TimeAndSale),
    /// Regular trading hours trade event.
    Trade(Trade),
    /// Extended trading hours trade event.
    TradeETH(TradeETH),
    /// Order book event.
    Order(Order),
    /// Spread order book event.
    SpreadOrder(SpreadOrder),
    /// Analytic order book event.
    AnalyticOrder(AnalyticOrder),
    /// Generic message event.
    Message(Message),
}

impl MarketEvent {
    /// Returns the event type tag.
    pub const fn event_type(&self) -> EventType {
        match self {
            Self::Quote(_) => EventType::Quote,
            Self::Profile(_) => EventType::Profile,
            Self::Greeks(_) => EventType::Greeks,
            Self::Summary(_) => EventType::Summary,
            Self::Candle(_) => EventType::Candle,
            Self::TheoPrice(_) => EventType::TheoPrice,
            Self::Underlying(_) => EventType::Underlying,
            Self::Configuration(_) => EventType::Configuration,
            Self::OptionSale(_) => EventType::OptionSale,
            Self::Series(_) => EventType::Series,
            Self::TimeAndSale(_) => EventType::TimeAndSale,
            Self::Trade(_) => EventType::Trade,
            Self::TradeETH(_) => EventType::TradeETH,
            Self::Order(_) => EventType::Order,
            Self::SpreadOrder(_) => EventType::SpreadOrder,
            Self::AnalyticOrder(_) => EventType::AnalyticOrder,
            Self::Message(_) => EventType::Message,
        }
    }

    /// Returns the event symbol.
    pub fn event_symbol(&self) -> &str {
        match self {
            Self::Quote(e) => &e.event_symbol,
            Self::Profile(e) => &e.event_symbol,
            Self::Greeks(e) => &e.event_symbol,
            Self::Summary(e) => &e.event_symbol,
            Self::Candle(e) => &e.event_symbol,
            Self::TheoPrice(e) => &e.event_symbol,
            Self::Underlying(e) => &e.event_symbol,
            Self::Configuration(e) => &e.event_symbol,
            Self::OptionSale(e) => &e.event_symbol,
            Self::Series(e) => &e.event_symbol,
            Self::TimeAndSale(e) => &e.event_symbol,
            Self::Trade(e) => &e.event_symbol,
            Self::TradeETH(e) => &e.event_symbol,
            Self::Order(e) => &e.event_symbol,
            Self::SpreadOrder(e) => &e.event_symbol,
            Self::AnalyticOrder(e) => &e.event_symbol,
            Self::Message(e) => &e.event_symbol,
        }
    }
}

impl TryFrom<&FeedEvent> for MarketEvent {
    type Error = EventDecodeError;

    fn try_from(event: &FeedEvent) -> Result<Self, Self::Error> {
        let kind = event
            .event_type()
            .parse::<EventType>()
            .map_err(|_| EventDecodeError::UnknownType(event.event_type().to_owned()))?;
        match kind {
            EventType::Quote => Ok(Self::Quote(Quote::try_from(event)?)),
            EventType::Profile => Ok(Self::Profile(Profile::try_from(event)?)),
            EventType::Greeks => Ok(Self::Greeks(Greeks::try_from(event)?)),
            EventType::Summary => Ok(Self::Summary(Summary::try_from(event)?)),
            EventType::Candle => Ok(Self::Candle(Candle::try_from(event)?)),
            EventType::TheoPrice => Ok(Self::TheoPrice(TheoPrice::try_from(event)?)),
            EventType::Underlying => Ok(Self::Underlying(Underlying::try_from(event)?)),
            EventType::Configuration => Ok(Self::Configuration(Configuration::try_from(event)?)),
            EventType::OptionSale => Ok(Self::OptionSale(OptionSale::try_from(event)?)),
            EventType::Series => Ok(Self::Series(Series::try_from(event)?)),
            EventType::TimeAndSale => Ok(Self::TimeAndSale(TimeAndSale::try_from(event)?)),
            EventType::Trade => Ok(Self::Trade(Trade::try_from(event)?)),
            EventType::TradeETH => Ok(Self::TradeETH(TradeETH::try_from(event)?)),
            EventType::Order => Ok(Self::Order(Order::try_from(event)?)),
            EventType::SpreadOrder => Ok(Self::SpreadOrder(SpreadOrder::try_from(event)?)),
            EventType::AnalyticOrder => Ok(Self::AnalyticOrder(AnalyticOrder::try_from(event)?)),
            EventType::Message => Ok(Self::Message(Message::try_from(event)?)),
        }
    }
}
