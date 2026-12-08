use std::fmt;
use std::str::FromStr;

use iceoryx2::prelude::ZeroCopySend;

pub const MAX_SYMBOLS: usize = 30;
pub const SYMBOL_LEN: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MsgError {
    InvalidValue { field: &'static str, value: u8 },
    InvalidSymbol(String),
    InvalidPrice(String),
    InvalidText(String),
}

impl fmt::Display for MsgError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MsgError::InvalidValue { field, value } => write!(f, "invalid {field} value {value}"),
            MsgError::InvalidSymbol(text) => write!(f, "invalid symbol '{text}'"),
            MsgError::InvalidPrice(text) => write!(f, "invalid price '{text}'"),
            MsgError::InvalidText(text) => write!(f, "text does not fit: '{text}'"),
        }
    }
}

impl std::error::Error for MsgError {}

// ---------- Price: fixed point, nano-dollars ----------

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, ZeroCopySend)]
#[repr(C)]
pub struct Price(i64);

const MAX_EXACT_NANOS: f64 = 9_007_199_254_740_992.0;

impl Price {
    pub const SCALE: i64 = 1_000_000_000;
    pub const ZERO: Price = Price(0);

    pub const fn from_nanos(nanos: i64) -> Self {
        Self(nanos)
    }

    pub const fn from_cents(cents: i64) -> Self {
        Self(cents * (Self::SCALE / 100))
    }

    pub const fn nanos(self) -> i64 {
        self.0
    }

    pub fn from_f64(dollars: f64) -> Result<Self, MsgError> {
        let nanos = (dollars * Self::SCALE as f64).round();
        if !nanos.is_finite() || nanos.abs() >= MAX_EXACT_NANOS {
            return Err(MsgError::InvalidPrice(dollars.to_string()));
        }
        Ok(Self(nanos as i64))
    }

    pub fn to_f64(self) -> f64 {
        self.0 as f64 / Self::SCALE as f64
    }
}

impl std::ops::Add for Price {
    type Output = Price;

    fn add(self, other: Price) -> Price {
        Price(self.0 + other.0)
    }
}

impl std::ops::Sub for Price {
    type Output = Price;

    fn sub(self, other: Price) -> Price {
        Price(self.0 - other.0)
    }
}

impl FromStr for Price {
    type Err = MsgError;

    fn from_str(text: &str) -> Result<Self, MsgError> {
        let invalid = || MsgError::InvalidPrice(text.to_string());
        let (negative, unsigned) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let digits_only = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
        if whole.is_empty() || !digits_only(whole) || !digits_only(fraction) || fraction.len() > 9 {
            return Err(invalid());
        }
        let whole: i64 = whole.parse().map_err(|_| invalid())?;
        let fraction_nanos: i64 = format!("{fraction:0<9}").parse().map_err(|_| invalid())?;
        let nanos = whole
            .checked_mul(Self::SCALE)
            .and_then(|n| n.checked_add(fraction_nanos))
            .ok_or_else(invalid)?;
        Ok(Self(if negative { -nanos } else { nanos }))
    }
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sign = if self.0 < 0 { "-" } else { "" };
        let abs = self.0.unsigned_abs();
        let whole = abs / Self::SCALE as u64;
        let fraction = format!("{:09}", abs % Self::SCALE as u64);
        let trimmed = fraction.trim_end_matches('0');
        let shown = if trimmed.len() < 2 { &fraction[..2] } else { trimmed };
        write!(f, "{sign}{whole}.{shown}")
    }
}

impl fmt::Debug for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Price({self})")
    }
}

// ---------- Symbol: fixed 16 ASCII bytes, zero padded ----------

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, ZeroCopySend)]
#[repr(C)]
pub struct Symbol([u8; SYMBOL_LEN]);

impl Symbol {
    pub fn new(text: &str) -> Result<Self, MsgError> {
        let bytes = text.as_bytes();
        let allowed = |b: &u8| b.is_ascii_uppercase() || b.is_ascii_digit() || matches!(b, b'.' | b'/' | b'-');
        if bytes.is_empty() || bytes.len() > SYMBOL_LEN || !bytes.iter().all(allowed) {
            return Err(MsgError::InvalidSymbol(text.to_string()));
        }
        let mut out = [0u8; SYMBOL_LEN];
        out[..bytes.len()].copy_from_slice(bytes);
        Ok(Self(out))
    }

    pub fn as_str(&self) -> &str {
        text(&self.0)
    }

    pub fn is_empty(&self) -> bool {
        self.0[0] == 0
    }
}

impl FromStr for Symbol {
    type Err = MsgError;

    fn from_str(text: &str) -> Result<Self, MsgError> {
        Symbol::new(text)
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

impl fmt::Debug for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Symbol({})", self.as_str())
    }
}

// ---------- short fixed-size text fields ----------

pub fn text<const N: usize>(bytes: &[u8; N]) -> &str {
    let len = bytes.iter().position(|&b| b == 0).unwrap_or(N);
    std::str::from_utf8(&bytes[..len]).unwrap_or("?")
}

pub fn fixed_text<const N: usize>(value: &str) -> Result<[u8; N], MsgError> {
    if value.len() > N || !value.is_ascii() || value.contains('\0') {
        return Err(MsgError::InvalidText(value.to_string()));
    }
    let mut out = [0u8; N];
    out[..value.len()].copy_from_slice(value.as_bytes());
    Ok(out)
}

pub fn fixed_text_lossy<const N: usize>(value: &str) -> [u8; N] {
    let mut out = [0u8; N];
    let clean = value.bytes().filter(|b| b.is_ascii() && *b != 0).take(N);
    for (slot, byte) in out.iter_mut().zip(clean) {
        *slot = byte;
    }
    out
}

// ---------- enums stored as one checked byte ----------

macro_rules! byte_enum {
    ($name:ident, $byte:ident { $($variant:ident = $value:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        #[repr(u8)]
        pub enum $name {
            $($variant = $value),+
        }

        impl TryFrom<u8> for $name {
            type Error = MsgError;

            fn try_from(value: u8) -> Result<Self, MsgError> {
                match value {
                    $($value => Ok(Self::$variant),)+
                    _ => Err(MsgError::InvalidValue { field: stringify!($name), value }),
                }
            }
        }

        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, ZeroCopySend)]
        #[repr(C)]
        pub struct $byte(u8);

        impl $byte {
            pub fn get(self) -> Result<$name, MsgError> {
                $name::try_from(self.0)
            }

            pub fn raw(self) -> u8 {
                self.0
            }

            pub fn from_raw(value: u8) -> Self {
                Self(value)
            }
        }

        impl From<$name> for $byte {
            fn from(value: $name) -> Self {
                Self(value as u8)
            }
        }
    };
}

byte_enum!(Subscription, SubscriptionByte { Pending = 0, Active = 1, Rejected = 2 });
byte_enum!(Upstream, UpstreamByte { Connecting = 0, Live = 1, Reconnecting = 2, AuthFailed = 3 });
byte_enum!(Session, SessionByte { Closed = 0, Pre = 1, Regular = 2, After = 3 });
byte_enum!(BarKind, BarKindByte { Minute = 0, Updated = 1, Backfill = 2 });
byte_enum!(LiveFeed, LiveFeedByte { Iex = 0, Sip = 1, Test = 2 });
byte_enum!(RequestKind, RequestKindByte { AddSymbol = 0, RemoveSymbol = 1, TodayBars = 2 });
byte_enum!(ResponseKind, ResponseKindByte { Ok = 0, Rejected = 1, Bar = 2, End = 3 });

// ---------- market data ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[repr(C)]
#[type_name("trading_bot::v1::TopOfBook")]
pub struct TopOfBook {
    pub seq: u64,
    pub ts_ns: i64,
    pub recv_ns: i64,
    pub bid: Price,
    pub ask: Price,
    pub bid_size: u64,
    pub ask_size: u64,
    pub symbol: Symbol,
    pub bid_exchange: u8,
    pub ask_exchange: u8,
    pub _pad: [u8; 6],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[repr(C)]
#[type_name("trading_bot::v1::Trade")]
pub struct Trade {
    pub seq: u64,
    pub ts_ns: i64,
    pub recv_ns: i64,
    pub trade_id: u64,
    pub price: Price,
    pub size: u64,
    pub symbol: Symbol,
    pub exchange: u8,
    pub tape: u8,
    pub _pad: [u8; 6],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[repr(C)]
#[type_name("trading_bot::v1::LiveBar")]
pub struct LiveBar {
    pub seq: u64,
    pub ts_ns: i64,
    pub recv_ns: i64,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub volume: u64,
    pub trade_count: u64,
    pub vwap: Price,
    pub symbol: Symbol,
    pub kind: BarKindByte,
    pub _pad: [u8; 7],
}

// ---------- state: one row per symbol, and the full snapshot ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[repr(C)]
#[type_name("trading_bot::v1::SymbolState")]
pub struct SymbolState {
    pub top_of_book: TopOfBook,
    pub last_trade: Trade,
    pub day_volume: u64,
    pub last_update_ns: i64,
    pub symbol: Symbol,
    pub trading_status: [u8; 4],
    pub reason: [u8; 8],
    pub subscription: SubscriptionByte,
    pub _pad: [u8; 3],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[repr(C)]
#[type_name("trading_bot::v1::MdSnapshot")]
pub struct MdSnapshot {
    pub seq: u64,
    pub ts_ns: i64,
    pub started_ns: i64,
    /// The gateway's timestamps are `raw counter (CLOCK_MONOTONIC_RAW) + clock_offset_ns`.
    pub clock_offset_ns: i64,
    /// How exact the gateway's clock is (half the NTP round trip); 0 if it isn't calibrated.
    pub clock_error_ns: i64,
    pub symbol_count: u32,
    pub upstream: UpstreamByte,
    pub session: SessionByte,
    pub feed: LiveFeedByte,
    pub _pad: [u8; 1],
    pub symbols: [SymbolState; MAX_SYMBOLS],
}

impl MdSnapshot {
    pub fn symbols(&self) -> &[SymbolState] {
        &self.symbols[..(self.symbol_count as usize).min(MAX_SYMBOLS)]
    }
}

// ---------- commands (request/response) ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ZeroCopySend)]
#[repr(C)]
#[type_name("trading_bot::v1::MdRequest")]
pub struct MdRequest {
    pub symbol: Symbol,
    pub kind: RequestKindByte,
    pub _pad: [u8; 7],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ZeroCopySend)]
#[repr(C)]
#[type_name("trading_bot::v1::MdResponse")]
pub struct MdResponse {
    pub bar: LiveBar,
    pub message: [u8; 64],
    pub kind: ResponseKindByte,
    pub _pad: [u8; 7],
}

impl Default for MdResponse {
    fn default() -> Self {
        Self { bar: LiveBar::default(), message: [0; 64], kind: ResponseKindByte::default(), _pad: [0; 7] }
    }
}

impl MdRequest {
    pub fn new(kind: RequestKind, symbol: Symbol) -> Self {
        Self { symbol, kind: kind.into(), ..Default::default() }
    }
}

impl MdResponse {
    pub fn ok(message: &str) -> Self {
        Self { message: fixed_text_lossy(message), kind: ResponseKind::Ok.into(), ..Default::default() }
    }

    pub fn rejected(message: &str) -> Self {
        Self { message: fixed_text_lossy(message), kind: ResponseKind::Rejected.into(), ..Default::default() }
    }

    pub fn bar(bar: LiveBar) -> Self {
        Self { bar, kind: ResponseKind::Bar.into(), ..Default::default() }
    }

    pub fn end() -> Self {
        Self { kind: ResponseKind::End.into(), ..Default::default() }
    }

    pub fn message(&self) -> &str {
        text(&self.message)
    }

    /// `Ok`, `Rejected` and `End` close a request; `Bar` is followed by more responses.
    pub fn is_last(&self) -> bool {
        !matches!(self.kind.get(), Ok(ResponseKind::Bar))
    }
}

impl LiveFeed {
    pub fn as_str(self) -> &'static str {
        match self {
            LiveFeed::Iex => "iex",
            LiveFeed::Sip => "sip",
            LiveFeed::Test => "test",
        }
    }
}

impl FromStr for LiveFeed {
    type Err = MsgError;

    fn from_str(text: &str) -> Result<Self, MsgError> {
        match text {
            "iex" => Ok(LiveFeed::Iex),
            "sip" => Ok(LiveFeed::Sip),
            "test" => Ok(LiveFeed::Test),
            other => Err(MsgError::InvalidText(other.to_string())),
        }
    }
}

impl fmt::Display for LiveFeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const _: () = {
    assert!(size_of::<Price>() == 8);
    assert!(size_of::<Symbol>() == 16);
    assert!(size_of::<TopOfBook>() == 80);
    assert!(size_of::<Trade>() == 72);
    assert!(size_of::<LiveBar>() == 104);
    assert!(size_of::<SymbolState>() == 200);
    assert!(size_of::<MdSnapshot>() == 48 + 200 * MAX_SYMBOLS);
    assert!(size_of::<MdRequest>() == 24);
    assert!(size_of::<MdResponse>() == 176);
    assert!(align_of::<MdSnapshot>() == 8);
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_prints_prices_exactly() {
        let price: Price = "189.10".parse().unwrap();
        assert_eq!(price.nanos(), 189_100_000_000);
        assert_eq!(price.to_string(), "189.10");
        assert_eq!("0.0001".parse::<Price>().unwrap().to_string(), "0.0001");
        assert_eq!("-1.5".parse::<Price>().unwrap().to_string(), "-1.50");
        assert_eq!("42".parse::<Price>().unwrap(), Price::from_cents(4200));
        assert_eq!(Price::from_nanos(1).to_string(), "0.000000001");
    }

    #[test]
    fn rejects_bad_prices() {
        for bad in ["", ".5", "1.2.3", "abc", "1.0000000001", "1e5", "99999999999999999999"] {
            assert!(bad.parse::<Price>().is_err(), "{bad} should be rejected");
        }
        assert!(Price::from_f64(f64::NAN).is_err());
        assert!(Price::from_f64(1e10).is_err());
    }

    #[test]
    fn comparisons_are_exact_where_floats_are_not() {
        assert_ne!(0.1 + 0.2, 0.3);
        let sum = "0.1".parse::<Price>().unwrap() + "0.2".parse::<Price>().unwrap();
        assert_eq!(sum, "0.3".parse::<Price>().unwrap());
    }

    #[test]
    fn json_numbers_convert_to_the_exact_decimal() {
        let mut checked = 0;
        for dollars in (0..1_000_000i64).step_by(7919) {
            for fraction in ["", ".01", ".1", ".99", ".0001", ".1234", ".5555", ".9999"] {
                let text = format!("{dollars}{fraction}");
                let from_json: f64 = serde_json::from_str(&text).unwrap();
                assert_eq!(Price::from_f64(from_json).unwrap(), text.parse::<Price>().unwrap(), "{text}");
                checked += 1;
            }
        }
        assert!(checked > 1000);
    }

    #[test]
    fn symbols_are_validated_and_round_trip() {
        let symbol = Symbol::new("BRK.B").unwrap();
        assert_eq!(symbol.as_str(), "BRK.B");
        assert_eq!(symbol.to_string(), "BRK.B");
        assert!(Symbol::new("ABCDEFGHIJKLMNOPQ").is_err());
        assert!(Symbol::new("aapl").is_err());
        assert!(Symbol::new("").is_err());
        assert!(Symbol::new("A B").is_err());
        assert_eq!(Symbol::new("ABCDEFGHIJKLMNOP").unwrap().as_str(), "ABCDEFGHIJKLMNOP");
        assert!(Symbol::default().is_empty());
    }

    #[test]
    fn enum_bytes_are_checked() {
        let byte: SessionByte = Session::Regular.into();
        assert_eq!(byte.get(), Ok(Session::Regular));
        assert_eq!(
            SessionByte::from_raw(9).get(),
            Err(MsgError::InvalidValue { field: "Session", value: 9 })
        );
        assert_eq!(UpstreamByte::default().get(), Ok(Upstream::Connecting));
        assert_eq!(SubscriptionByte::default().get(), Ok(Subscription::Pending));
    }

    #[test]
    fn fixed_text_fields() {
        let code: [u8; 4] = fixed_text("H").unwrap();
        assert_eq!(text(&code), "H");
        assert!(fixed_text::<4>("TOOLONG").is_err());
        let lossy: [u8; 8] = fixed_text_lossy("LUDP-long-reason");
        assert_eq!(text(&lossy), "LUDP-lon");
    }

    #[test]
    fn responses_know_when_a_request_is_finished() {
        let ok = MdResponse::ok("added MSFT");
        assert_eq!(ok.message(), "added MSFT");
        assert!(ok.is_last());
        assert!(MdResponse::rejected("watchlist full").is_last());
        assert!(MdResponse::end().is_last());
        assert!(!MdResponse::bar(LiveBar::default()).is_last());
        assert_eq!("test".parse::<LiveFeed>(), Ok(LiveFeed::Test));
        assert!("otc".parse::<LiveFeed>().is_err());
    }

    #[test]
    fn snapshot_only_exposes_used_rows() {
        let mut snapshot = MdSnapshot { symbol_count: 2, ..Default::default() };
        assert_eq!(snapshot.symbols().len(), 2);
        snapshot.symbol_count = 1000;
        assert_eq!(snapshot.symbols().len(), MAX_SYMBOLS);
    }

    #[test]
    fn types_travel_through_iceoryx2() {
        use iceoryx2::prelude::*;
        set_log_level(LogLevel::Error);
        let node = NodeBuilder::new().create::<local::Service>().unwrap();
        let service = node
            .service_builder(&"msg_test/top_of_book".try_into().unwrap())
            .publish_subscribe::<TopOfBook>()
            .open_or_create()
            .unwrap();
        let publisher = service.publisher_builder().create().unwrap();
        let subscriber = service.subscriber_builder().create().unwrap();
        let sent = TopOfBook {
            seq: 7,
            symbol: Symbol::new("AAPL").unwrap(),
            bid: "189.10".parse().unwrap(),
            ask: "189.12".parse().unwrap(),
            bid_size: 3,
            ask_size: 5,
            ..Default::default()
        };
        publisher.send_copy(sent).unwrap();
        let received = subscriber.receive().unwrap().expect("one sample");
        assert_eq!(*received, sent);
    }
}
