use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::msg::{BarKind, LiveBar, MsgError, Price, Symbol, TopOfBook, Trade, fixed_text_lossy};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "lowercase")]
pub enum ClientMsg {
    Auth { key: String, secret: String },
    Subscribe(Channels),
    Unsubscribe(Channels),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Channels {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub trades: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quotes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bars: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub updated_bars: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub daily_bars: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub statuses: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lulds: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub corrections: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cancel_errors: Vec<String>,
}

impl Channels {
    /// The channels the gateway uses for every symbol. Alpaca's `quotes` channel carries top of book.
    pub fn for_symbols(symbols: &[String]) -> Self {
        Self {
            trades: symbols.to_vec(),
            quotes: symbols.to_vec(),
            bars: symbols.to_vec(),
            updated_bars: symbols.to_vec(),
            statuses: symbols.to_vec(),
            ..Default::default()
        }
    }

    pub fn data_symbols(&self) -> Vec<String> {
        let mut symbols: Vec<String> =
            self.trades.iter().chain(&self.quotes).chain(&self.bars).cloned().collect();
        symbols.sort();
        symbols.dedup();
        symbols
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "T")]
pub enum ServerMsg {
    #[serde(rename = "success")]
    Success { msg: String },
    #[serde(rename = "error")]
    Error { code: u16, msg: String },
    #[serde(rename = "subscription")]
    Subscription(Channels),
    #[serde(rename = "t")]
    Trade(WireTrade),
    #[serde(rename = "q")]
    TopOfBook(WireTopOfBook),
    #[serde(rename = "b")]
    Bar(WireBar),
    #[serde(rename = "u")]
    UpdatedBar(WireBar),
    #[serde(rename = "d")]
    DailyBar(WireBar),
    #[serde(rename = "s")]
    Status(WireStatus),
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireTrade {
    #[serde(rename = "S")]
    pub symbol: String,
    #[serde(rename = "i")]
    pub id: u64,
    #[serde(rename = "x")]
    pub exchange: String,
    #[serde(rename = "p")]
    pub price: f64,
    #[serde(rename = "s")]
    pub size: u64,
    #[serde(rename = "c", default)]
    pub conditions: Vec<String>,
    #[serde(rename = "t")]
    pub ts: DateTime<Utc>,
    #[serde(rename = "z", default)]
    pub tape: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireTopOfBook {
    #[serde(rename = "S")]
    pub symbol: String,
    #[serde(rename = "bx")]
    pub bid_exchange: String,
    #[serde(rename = "bp")]
    pub bid: f64,
    #[serde(rename = "bs")]
    pub bid_size: u64,
    #[serde(rename = "ax")]
    pub ask_exchange: String,
    #[serde(rename = "ap")]
    pub ask: f64,
    #[serde(rename = "as")]
    pub ask_size: u64,
    #[serde(rename = "c", default)]
    pub conditions: Vec<String>,
    #[serde(rename = "t")]
    pub ts: DateTime<Utc>,
    #[serde(rename = "z", default)]
    pub tape: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireBar {
    #[serde(rename = "S")]
    pub symbol: String,
    #[serde(rename = "o")]
    pub open: f64,
    #[serde(rename = "h")]
    pub high: f64,
    #[serde(rename = "l")]
    pub low: f64,
    #[serde(rename = "c")]
    pub close: f64,
    #[serde(rename = "v")]
    pub volume: u64,
    #[serde(rename = "n")]
    pub trade_count: u64,
    #[serde(rename = "vw")]
    pub vwap: f64,
    #[serde(rename = "t")]
    pub ts: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireStatus {
    #[serde(rename = "S")]
    pub symbol: String,
    #[serde(rename = "sc")]
    pub status_code: String,
    #[serde(rename = "sm", default)]
    pub status_message: String,
    #[serde(rename = "rc", default)]
    pub reason_code: String,
    #[serde(rename = "rm", default)]
    pub reason_message: String,
    #[serde(rename = "t")]
    pub ts: DateTime<Utc>,
    #[serde(rename = "z", default)]
    pub tape: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatusUpdate {
    pub symbol: Symbol,
    pub ts_ns: i64,
    pub trading_status: [u8; 4],
    pub reason: [u8; 8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarketEvent {
    TopOfBook(TopOfBook),
    Trade(Trade),
    Bar(LiveBar),
    Status(StatusUpdate),
}

impl MarketEvent {
    pub fn symbol(&self) -> Symbol {
        match self {
            MarketEvent::TopOfBook(top) => top.symbol,
            MarketEvent::Trade(trade) => trade.symbol,
            MarketEvent::Bar(bar) => bar.symbol,
            MarketEvent::Status(status) => status.symbol,
        }
    }

    /// Stamps the time we received the message (nanoseconds since 1970, UTC).
    pub fn set_recv_ns(&mut self, recv_ns: i64) {
        match self {
            MarketEvent::TopOfBook(top) => top.recv_ns = recv_ns,
            MarketEvent::Trade(trade) => trade.recv_ns = recv_ns,
            MarketEvent::Bar(bar) => bar.recv_ns = recv_ns,
            MarketEvent::Status(_) => {}
        }
    }
}

pub fn ts_ns(ts: DateTime<Utc>) -> i64 {
    ts.timestamp_nanos_opt().unwrap_or(i64::MAX)
}

fn first_byte(text: &str) -> u8 {
    text.bytes().next().unwrap_or(0)
}

fn byte_text(byte: u8) -> String {
    if byte == 0 { String::new() } else { (byte as char).to_string() }
}

impl ServerMsg {
    /// Converts a data message into our types. Control messages and kinds we don't use give `Ok(None)`.
    pub fn into_event(self) -> Result<Option<MarketEvent>, MsgError> {
        let event = match self {
            ServerMsg::TopOfBook(top) => MarketEvent::TopOfBook(TopOfBook::try_from(&top)?),
            ServerMsg::Trade(trade) => MarketEvent::Trade(Trade::try_from(&trade)?),
            ServerMsg::Bar(bar) => MarketEvent::Bar(bar.to_live_bar(BarKind::Minute)?),
            ServerMsg::UpdatedBar(bar) => MarketEvent::Bar(bar.to_live_bar(BarKind::Updated)?),
            ServerMsg::Status(status) => MarketEvent::Status(StatusUpdate {
                symbol: Symbol::new(&status.symbol)?,
                ts_ns: ts_ns(status.ts),
                trading_status: fixed_text_lossy(&status.status_code),
                reason: fixed_text_lossy(&status.reason_code),
            }),
            _ => return Ok(None),
        };
        Ok(Some(event))
    }
}

impl TryFrom<&WireTopOfBook> for TopOfBook {
    type Error = MsgError;

    fn try_from(wire: &WireTopOfBook) -> Result<Self, MsgError> {
        Ok(TopOfBook {
            ts_ns: ts_ns(wire.ts),
            bid: Price::from_f64(wire.bid)?,
            ask: Price::from_f64(wire.ask)?,
            bid_size: wire.bid_size,
            ask_size: wire.ask_size,
            symbol: Symbol::new(&wire.symbol)?,
            bid_exchange: first_byte(&wire.bid_exchange),
            ask_exchange: first_byte(&wire.ask_exchange),
            ..Default::default()
        })
    }
}

impl From<&TopOfBook> for WireTopOfBook {
    fn from(top: &TopOfBook) -> Self {
        WireTopOfBook {
            symbol: top.symbol.to_string(),
            bid_exchange: byte_text(top.bid_exchange),
            bid: top.bid.to_f64(),
            bid_size: top.bid_size,
            ask_exchange: byte_text(top.ask_exchange),
            ask: top.ask.to_f64(),
            ask_size: top.ask_size,
            conditions: vec!["R".to_string()],
            ts: DateTime::from_timestamp_nanos(top.ts_ns),
            tape: "C".to_string(),
        }
    }
}

impl TryFrom<&WireTrade> for Trade {
    type Error = MsgError;

    fn try_from(wire: &WireTrade) -> Result<Self, MsgError> {
        Ok(Trade {
            ts_ns: ts_ns(wire.ts),
            trade_id: wire.id,
            price: Price::from_f64(wire.price)?,
            size: wire.size,
            symbol: Symbol::new(&wire.symbol)?,
            exchange: first_byte(&wire.exchange),
            tape: first_byte(&wire.tape),
            ..Default::default()
        })
    }
}

impl From<&Trade> for WireTrade {
    fn from(trade: &Trade) -> Self {
        WireTrade {
            symbol: trade.symbol.to_string(),
            id: trade.trade_id,
            exchange: byte_text(trade.exchange),
            price: trade.price.to_f64(),
            size: trade.size,
            conditions: vec!["@".to_string()],
            ts: DateTime::from_timestamp_nanos(trade.ts_ns),
            tape: byte_text(trade.tape),
        }
    }
}

impl WireBar {
    pub fn to_live_bar(&self, kind: BarKind) -> Result<LiveBar, MsgError> {
        Ok(LiveBar {
            ts_ns: ts_ns(self.ts),
            open: Price::from_f64(self.open)?,
            high: Price::from_f64(self.high)?,
            low: Price::from_f64(self.low)?,
            close: Price::from_f64(self.close)?,
            volume: self.volume,
            trade_count: self.trade_count,
            vwap: Price::from_f64(self.vwap)?,
            symbol: Symbol::new(&self.symbol)?,
            kind: kind.into(),
            ..Default::default()
        })
    }
}

impl From<&LiveBar> for WireBar {
    fn from(bar: &LiveBar) -> Self {
        WireBar {
            symbol: bar.symbol.to_string(),
            open: bar.open.to_f64(),
            high: bar.high.to_f64(),
            low: bar.low.to_f64(),
            close: bar.close.to_f64(),
            volume: bar.volume,
            trade_count: bar.trade_count,
            vwap: bar.vwap.to_f64(),
            ts: DateTime::from_timestamp_nanos(bar.ts_ns),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::msg::text;

    fn parse(json: &str) -> Vec<ServerMsg> {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn parses_control_messages_from_the_docs() {
        assert_eq!(
            parse(r#"[{"T":"success","msg":"connected"}]"#),
            vec![ServerMsg::Success { msg: "connected".into() }]
        );
        assert_eq!(
            parse(r#"[{"T":"error","code":406,"msg":"connection limit exceeded"}]"#),
            vec![ServerMsg::Error { code: 406, msg: "connection limit exceeded".into() }]
        );
        let json = r#"[{"T":"subscription","trades":["AAPL"],"quotes":["AMD","CLDR"],"bars":["*"],"updatedBars":[],"dailyBars":["VOO"],"statuses":["*"],"lulds":[],"corrections":["AAPL"],"cancelErrors":["AAPL"]}]"#;
        let ServerMsg::Subscription(channels) = &parse(json)[0] else { panic!("not a subscription") };
        assert_eq!(channels.quotes, vec!["AMD", "CLDR"]);
        assert_eq!(channels.cancel_errors, vec!["AAPL"]);
        assert_eq!(channels.data_symbols(), vec!["*", "AAPL", "AMD", "CLDR"]);
    }

    #[test]
    fn converts_top_of_book_from_the_docs() {
        let json = r#"[{"T":"q","S":"AMD","bx":"U","bp":87.66,"bs":1,"ax":"Q","ap":87.68,"as":4,"t":"2021-02-22T15:51:45.335689322Z","c":["R"],"z":"C"}]"#;
        let event = parse(json).remove(0).into_event().unwrap().unwrap();
        let MarketEvent::TopOfBook(top) = event else { panic!("not top of book") };
        assert_eq!(top.symbol.as_str(), "AMD");
        assert_eq!(top.bid, "87.66".parse().unwrap());
        assert_eq!(top.ask, "87.68".parse().unwrap());
        assert_eq!((top.bid_size, top.ask_size), (1, 4));
        assert_eq!((top.bid_exchange, top.ask_exchange), (b'U', b'Q'));
        assert_eq!(top.ts_ns, 1_614_009_105_335_689_322);
    }

    #[test]
    fn converts_trade_and_bars_from_the_docs() {
        let trade = r#"[{"T":"t","i":96921,"S":"AAPL","x":"D","p":126.55,"s":1,"t":"2021-02-22T15:51:44.208Z","c":["@","I"],"z":"C"}]"#;
        let MarketEvent::Trade(trade) = parse(trade).remove(0).into_event().unwrap().unwrap() else { panic!() };
        assert_eq!((trade.trade_id, trade.size, trade.exchange, trade.tape), (96921, 1, b'D', b'C'));
        assert_eq!(trade.price, "126.55".parse().unwrap());

        let bar = r#"[{"T":"b","S":"SPY","o":388.985,"h":389.13,"l":388.975,"c":389.12,"v":49378,"n":461,"vw":389.062639,"t":"2021-02-22T19:15:00Z"},
                      {"T":"u","S":"SPY","o":388.985,"h":389.13,"l":388.975,"c":389.12,"v":49379,"n":462,"vw":389.062639,"t":"2021-02-22T19:15:00Z"}]"#;
        let mut messages = parse(bar);
        let MarketEvent::Bar(minute) = messages.remove(0).into_event().unwrap().unwrap() else { panic!() };
        let MarketEvent::Bar(updated) = messages.remove(0).into_event().unwrap().unwrap() else { panic!() };
        assert_eq!(minute.kind.get(), Ok(BarKind::Minute));
        assert_eq!(updated.kind.get(), Ok(BarKind::Updated));
        assert_eq!(minute.vwap, "389.062639".parse().unwrap());
        assert_eq!((minute.volume, minute.trade_count), (49378, 461));
    }

    #[test]
    fn converts_status_and_ignores_unused_kinds() {
        let json = r#"[{"T":"s","S":"AAPL","sc":"H","sm":"Trading Halt","rc":"T12","rm":"Trading Halted; For information requested by NASDAQ","t":"2021-02-22T19:15:00Z","z":"C"},
                       {"T":"l","S":"IONM","u":3.24,"d":2.65,"i":"B","t":"2023-04-06T13:34:45.565004401Z","z":"C"}]"#;
        let mut messages = parse(json);
        let MarketEvent::Status(status) = messages.remove(0).into_event().unwrap().unwrap() else { panic!() };
        assert_eq!((text(&status.trading_status), text(&status.reason)), ("H", "T12"));
        assert_eq!(messages[0], ServerMsg::Other);
        assert_eq!(messages.remove(0).into_event(), Ok(None));
    }

    #[test]
    fn client_messages_have_alpacas_shape() {
        let auth = ClientMsg::Auth { key: "k".into(), secret: "s".into() };
        assert_eq!(serde_json::to_string(&auth).unwrap(), r#"{"action":"auth","key":"k","secret":"s"}"#);
        let subscribe = ClientMsg::Subscribe(Channels::for_symbols(&["AAPL".to_string()]));
        assert_eq!(
            serde_json::to_string(&subscribe).unwrap(),
            r#"{"action":"subscribe","trades":["AAPL"],"quotes":["AAPL"],"bars":["AAPL"],"updatedBars":["AAPL"],"statuses":["AAPL"]}"#
        );
        let parsed: ClientMsg = serde_json::from_str(r#"{"action":"unsubscribe","quotes":["FAKEPACA"]}"#).unwrap();
        assert_eq!(parsed, ClientMsg::Unsubscribe(Channels { quotes: vec!["FAKEPACA".into()], ..Default::default() }));
    }

    #[test]
    fn our_types_round_trip_through_the_wire_format() {
        let top = TopOfBook {
            ts_ns: 1_614_009_105_335_689_322,
            bid: "189.10".parse().unwrap(),
            ask: "189.12".parse().unwrap(),
            bid_size: 3,
            ask_size: 5,
            symbol: Symbol::new("AAPL").unwrap(),
            bid_exchange: b'V',
            ask_exchange: b'V',
            ..Default::default()
        };
        let json = serde_json::to_string(&vec![ServerMsg::TopOfBook(WireTopOfBook::from(&top))]).unwrap();
        let MarketEvent::TopOfBook(back) = parse(&json).remove(0).into_event().unwrap().unwrap() else { panic!() };
        assert_eq!(back, top);
    }
}
