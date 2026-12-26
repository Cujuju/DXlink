//! Quote, trade, summary, profile, candle, option analytics, and control event structs.

use super::decode::define_event;

define_event! {
    /// Best bid and ask snapshot for a symbol.
    pub struct Quote ("Quote") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Sequence number distinguishing same-millisecond quotes.
        sequence: i64 => "sequence",
        /// Sub-millisecond nanoseconds part of the quote time.
        time_nano_part: i64 => "timeNanoPart",
        /// Bid timestamp in epoch milliseconds.
        bid_time: i64 => "bidTime",
        /// Bid exchange code.
        bid_exchange_code: str => "bidExchangeCode",
        /// Best bid price.
        bid_price: f64 => "bidPrice",
        /// Best bid size.
        bid_size: f64 => "bidSize",
        /// Ask timestamp in epoch milliseconds.
        ask_time: i64 => "askTime",
        /// Ask exchange code.
        ask_exchange_code: str => "askExchangeCode",
        /// Best ask price.
        ask_price: f64 => "askPrice",
        /// Best ask size.
        ask_size: f64 => "askSize",
    }
}

define_event! {
    /// Instrument profile and trading status metadata.
    pub struct Profile ("Profile") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Human-readable instrument description.
        description: str => "description",
        /// Short sale restriction state.
        short_sale_restriction: str => "shortSaleRestriction",
        /// Current trading status.
        trading_status: str => "tradingStatus",
        /// Reason for the current trading status.
        status_reason: str => "statusReason",
        /// Trading halt start timestamp in epoch milliseconds.
        halt_start_time: i64 => "haltStartTime",
        /// Trading halt end timestamp in epoch milliseconds.
        halt_end_time: i64 => "haltEndTime",
        /// Upper price limit.
        high_limit_price: f64 => "highLimitPrice",
        /// Lower price limit.
        low_limit_price: f64 => "lowLimitPrice",
        /// 52-week high price.
        high_52_week_price: f64 => "high52WeekPrice",
        /// 52-week low price.
        low_52_week_price: f64 => "low52WeekPrice",
        /// Instrument beta.
        beta: f64 => "beta",
        /// Earnings per share.
        earnings_per_share: f64 => "earningsPerShare",
        /// Annual dividend frequency.
        dividend_frequency: f64 => "dividendFrequency",
        /// Most recent ex-dividend amount.
        ex_dividend_amount: f64 => "exDividendAmount",
        /// Most recent ex-dividend day identifier.
        ex_dividend_day_id: i64 => "exDividendDayId",
        /// Total shares outstanding.
        shares: f64 => "shares",
        /// Free-float share count.
        free_float: f64 => "freeFloat",
    }
}

define_event! {
    /// Option pricing greeks and implied volatility snapshot.
    pub struct Greeks ("Greeks") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Event timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Computed option price.
        price: f64 => "price",
        /// Implied volatility.
        volatility: f64 => "volatility",
        /// Option delta.
        delta: f64 => "delta",
        /// Option gamma.
        gamma: f64 => "gamma",
        /// Option theta.
        theta: f64 => "theta",
        /// Option rho.
        rho: f64 => "rho",
        /// Option vega.
        vega: f64 => "vega",
    }
}

define_event! {
    /// Trading session summary snapshot.
    pub struct Summary ("Summary") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Current trading day identifier.
        day_id: i64 => "dayId",
        /// Session opening price.
        day_open_price: f64 => "dayOpenPrice",
        /// Session high price.
        day_high_price: f64 => "dayHighPrice",
        /// Session low price.
        day_low_price: f64 => "dayLowPrice",
        /// Session closing price.
        day_close_price: f64 => "dayClosePrice",
        /// Classification of the session closing price.
        day_close_price_type: str => "dayClosePriceType",
        /// Previous trading day identifier.
        prev_day_id: i64 => "prevDayId",
        /// Previous session closing price.
        prev_day_close_price: f64 => "prevDayClosePrice",
        /// Classification of the previous closing price.
        prev_day_close_price_type: str => "prevDayClosePriceType",
        /// Previous session total volume.
        prev_day_volume: f64 => "prevDayVolume",
        /// Open interest contract count.
        open_interest: i64 => "openInterest",
    }
}

define_event! {
    /// OHLCV candle bar event.
    pub struct Candle ("Candle") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Bar timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Number of trades aggregated in the bar.
        count: i64 => "count",
        /// Opening price.
        open: f64 => "open",
        /// Highest price.
        high: f64 => "high",
        /// Lowest price.
        low: f64 => "low",
        /// Closing price.
        close: f64 => "close",
        /// Total volume.
        volume: f64 => "volume",
        /// Volume-weighted average price (`vwap` or `VWAP`).
        vwap: f64 => "vwap" | "VWAP",
        /// Bid-side volume.
        bid_volume: f64 => "bidVolume",
        /// Ask-side volume.
        ask_volume: f64 => "askVolume",
        /// Implied volatility.
        imp_volatility: f64 => "impVolatility",
        /// Open interest.
        open_interest: f64 => "openInterest",
    }
}

define_event! {
    /// Theoretical option price snapshot.
    pub struct TheoPrice ("TheoPrice") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Computation timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Theoretical option price.
        price: f64 => "price",
        /// Underlying price used in the computation.
        underlying_price: f64 => "underlyingPrice",
        /// Theoretical delta.
        delta: f64 => "delta",
        /// Theoretical gamma.
        gamma: f64 => "gamma",
        /// Dividend rate input.
        dividend: f64 => "dividend",
        /// Interest rate input.
        interest: f64 => "interest",
    }
}

define_event! {
    /// Underlying volatility and option volume metrics.
    pub struct Underlying ("Underlying") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Event timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Implied volatility.
        volatility: f64 => "volatility",
        /// Front-month volatility.
        front_volatility: f64 => "frontVolatility",
        /// Back-month volatility.
        back_volatility: f64 => "backVolatility",
        /// Call option volume.
        call_volume: f64 => "callVolume",
        /// Put option volume.
        put_volume: f64 => "putVolume",
        /// Put-to-call volume ratio.
        put_call_ratio: f64 => "putCallRatio",
    }
}

define_event! {
    /// Per-expiration option series analytics.
    pub struct Series ("Series") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Indexed event snapshot flags.
        event_flags: i64 => "eventFlags",
        /// Unique indexed event identifier.
        index: i64 => "index",
        /// Event timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Expiration day identifier.
        expiration: i64 => "expiration",
        /// Series implied volatility.
        volatility: f64 => "volatility",
        /// Series call volume.
        call_volume: f64 => "callVolume",
        /// Series put volume.
        put_volume: f64 => "putVolume",
        /// Series put-to-call volume ratio.
        put_call_ratio: f64 => "putCallRatio",
        /// Implied forward price.
        forward_price: f64 => "forwardPrice",
        /// Implied dividend rate.
        dividend: f64 => "dividend",
        /// Implied interest rate.
        interest: f64 => "interest",
    }
}

define_event! {
    /// Regular trading hours last trade snapshot.
    pub struct Trade ("Trade") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Trade timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sub-millisecond nanoseconds part of the trade time.
        time_nano_part: i64 => "timeNanoPart",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Trade exchange code.
        exchange_code: str => "exchangeCode",
        /// Trade price.
        price: f64 => "price",
        /// Price change from the previous day close.
        change: f64 => "change",
        /// Trade size.
        size: f64 => "size",
        /// Trading day identifier.
        day_id: i64 => "dayId",
        /// Cumulative regular-hours volume.
        day_volume: f64 => "dayVolume",
        /// Cumulative regular-hours turnover.
        day_turnover: f64 => "dayTurnover",
        /// Tick direction indicator.
        tick_direction: str => "tickDirection",
        /// Whether the trade occurred in extended hours.
        extended_trading_hours: bool => "extendedTradingHours",
    }
}

define_event! {
    /// Extended trading hours last trade snapshot.
    pub struct TradeETH ("TradeETH") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Trade timestamp in epoch milliseconds.
        time: i64 => "time",
        /// Sub-millisecond nanoseconds part of the trade time.
        time_nano_part: i64 => "timeNanoPart",
        /// Sequence number within the millisecond.
        sequence: i64 => "sequence",
        /// Trade exchange code.
        exchange_code: str => "exchangeCode",
        /// Trade price.
        price: f64 => "price",
        /// Price change from the previous day close.
        change: f64 => "change",
        /// Trade size.
        size: f64 => "size",
        /// Trading day identifier.
        day_id: i64 => "dayId",
        /// Cumulative extended-hours volume.
        day_volume: f64 => "dayVolume",
        /// Cumulative extended-hours turnover.
        day_turnover: f64 => "dayTurnover",
        /// Tick direction indicator.
        tick_direction: str => "tickDirection",
        /// Whether the trade occurred in extended hours.
        extended_trading_hours: bool => "extendedTradingHours",
    }
}

define_event! {
    /// Configuration event with free-form attachment.
    pub struct Configuration ("Configuration") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Configuration version number.
        version: i64 => "version",
        /// Free-form configuration payload.
        attachment: value => "attachment",
    }
}

define_event! {
    /// Generic message event with free-form attachment.
    pub struct Message ("Message") {
        /// Server event timestamp in epoch milliseconds.
        event_time: i64 => "eventTime",
        /// Free-form message payload.
        attachment: value => "attachment",
    }
}
