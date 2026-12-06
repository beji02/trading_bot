# Retail platforms with order-entry APIs

Researched on 2026-12-06 for a retail client resident in Germany or Romania. Terms change often, so confirm eligibility and fees on the broker's own site before opening an account.

## Short list for this project

| Platform | Real shares? | APIs | Test env | Available DE / RO | API cost | Fit |
|---|---|---|---|---|---|---|
| **Interactive Brokers** | Yes: stocks, ETFs, futures, options, FX worldwide | TWS API (TCP socket protocol via TWS or IB Gateway), IBKR Web API (REST + WebSocket), FIX for larger clients | Paper account | Yes, via IBKR Ireland | No API fee. Commissions apply, with a per-order minimum (see notes). | ★ Main target. It covers every phase: stocks, then futures, then options. |
| **Alpaca** | Yes: US stocks and ETFs, crypto | REST + WebSocket Trading API | Free paper account, open to anyone | Paper: yes. Live for non-US residents is an **invite-only beta**. Alpaca Europe works through partners (B2B). | Free, no commission | ★ Best API to start paper trading. Live access from DE/RO is uncertain. |
| **Trading 212** | Yes, on Invest and ISA accounts | REST Public API (beta) | Demo environment | Yes | Free, no commission (FX fee on currency conversion) | Good for the **$10 live test**: fractional shares, no commission. Order types and rate limits are restrictive. |
| **Saxo** | Yes: stocks, ETFs, futures, options, FX (also CFDs) | OpenAPI (REST + streaming) | Free SIM environment | Check your country | Free API. Commissions are higher, and minimums vary by country. | Strong API. A live app needs a funded account and approval. |
| **tastytrade** | Yes: options-focused, plus stocks and futures | Open API (REST + streaming) | Sandbox (certification) environment | International accounts only in some countries: check DE/RO | Free API | Worth a look for the options phase if your country is accepted. |
| **eToro** | Real shares without leverage; CFDs with leverage | Public REST API | Demo endpoint | Yes (EU entity) | Free API; costs are in spreads and fees | Works, but it's a weak fit: limited order semantics and no order book access. |
| **Webull (EU)** | Yes | OpenAPI (developer.webull.eu) | — | Launched in Germany in 2026; no Romania launch announced | — | New. Confirm the OpenAPI is open to EU retail clients. |
| **comdirect** (German bank) | Yes: Xetra and German venues | REST API with OAuth2 and **a TAN per session** | **None**, so you test in production | Germany only, needs a German account | Free API; normal order fees | Curiosity only. Too slow and too manual for algorithmic trading. |
| **Consorsbank** (German bank) | Yes | Trading API (orders are drafted, then placed) with a session TAN | Sandbox | Germany. The product looks partner-focused, so check whether private customers can use it. | Free API | Same as comdirect. |

## CFD / forex brokers (you don't own the underlying)

With CFDs your counterparty is the broker. There's no exchange order book to sit in, so order book and market-making research doesn't carry over. These brokers are still useful for practising gateway and protocol work.

| Platform | APIs | Notes |
|---|---|---|
| **IG** | REST + streaming (Lightstreamer) for retail; FIX is institutional-only | Demo account. Historical data allowance is limited (users report ~10k points/week). |
| **Capital.com** | REST + WebSocket | Demo account, then live. A review says German retail clients are accepted. Sources disagree on the rate limits. |
| **OANDA** | v20 REST + streaming | Forex. Check which OANDA entity serves your country. |
| **cTrader brokers** (e.g. Pepperstone, IC Markets EU) | cTrader Open API (Protobuf over TCP/WebSocket); some brokers also offer **FIX** to retail | FIX access depends on the broker and sometimes needs a minimum balance. Good for practising FIX. |
| **MetaTrader 5 brokers** | MT5 terminal plus its official Python package | Common, but the terminal is a black box you script. It's not a real gateway. |

## Futures

| Route | Notes |
|---|---|
| **Interactive Brokers** | The simplest route: same account and same API as for stocks. Covers Eurex and CME. |
| **NinjaTrader EU** | Launched in January 2026 as a CySEC-authorised firm, starting with the Netherlands and Germany. Automation is through NinjaScript or third-party connections. |
| **Rithmic / CQG via a futures broker (e.g. AMP)** | These are professional-grade APIs (Rithmic R\|Protocol, CQG WebAPI) and need a conformance test first. Monthly API fees are reported between $10–25 and $245 depending on the source, so confirm them. |
| **Tradovate** | Reported to require a funded account with at least $1,000 plus a $25/month API add-on, with CME data licensing extra. I found no confirmed EU API offering. |

## Crypto (from the earlier research)

Kraken, Coinbase Advanced, Bitvavo, Binance and Bybit all have free REST and WebSocket APIs with full order book data, and most have testnets. Which ones you can use depends on MiCA licensing in your country.

## No API: don't automate these

| Platform | Status |
|---|---|
| **XTB** | xAPI was **shut down on 2025-03-14**, with no replacement. |
| **Trade Republic, Scalable Capital, DEGIRO** | No official API. Unofficial libraries reverse-engineer the apps, which breaks the terms of service and puts the account at risk. |

## Notes and gotchas

- **IBKR commissions.** For US stocks, IBKR Pro tiered pricing is about $0.0035/share with a **$0.35 minimum per order**; fixed pricing is $0.005/share with a $1 minimum. Confirm current pricing. With $10, each round trip costs 7–20% of the capital, so a $10 IBKR account can only test the plumbing.
- **IBKR market data.** IBKR advertises free real-time, non-consolidated US stock data from Cboe One and IEX, with no NBBO. Other feeds are paid, and the fees are waived above certain commission levels.
- **IBKR TWS API.** You must run TWS or IB Gateway locally, and it restarts daily. The API is paced at roughly 50 messages/second. The wire protocol is documented well enough to write your own Rust client, which is a good gateway exercise.
- **Trading 212.** The official docs say live orders are **market orders only**. A community post says limit, stop and stop-limit orders were added, which is unconfirmed. Order placement is **not idempotent**, so a retry can create a duplicate order. Rate limits apply per account.
- **Saxo.** You must create a SIM app before requesting a live app. Live access needs a funded account and approval. Long-lived refresh tokens aren't offered to retail clients.
- **Rate limits.** Every retail API is rate limited, so live trading through any of them is at a seconds-to-minutes pace. HFT stays in the simulator, as the roadmap says.

## Sources
- IBKR market data pricing: https://www.interactivebrokers.com/en/pricing/market-data-pricing.php
- Alpaca non-US live trading beta: https://alpaca.markets/blog/non-us-live-trading-beta
- Alpaca live accounts for non-US residents: https://alpaca.markets/learn/live-trading-account-non-us
- Alpaca Europe account opening (Broker API): https://docs.alpaca.markets/eu/docs/account-opening
- Alpaca EEA passporting: https://alpaca.markets/blog/alpaca-completes-eea-passporting-to-29-countries-expanding-access-to-regulated-investment-services-across-europe/
- Trading 212 Public API: https://docs.trading212.com/api/equity-orders
- Trading 212 API update thread: https://community.trading212.com/t/trading-212-api-update/87988
- Saxo live app credentials for direct clients: https://www.developer.saxo/openapi/learn/direct-clients-request-for-openapi-application-credentials-for-the-live-environ
- Saxo OpenAPI for personal use: https://saxobank.zendesk.com/hc/en-us/articles/4416505486481-Can-I-use-OpenAPI-for-personal-use
- tastytrade Open API: https://tastytrade.com/api/
- tastytrade international accounts: https://tastytrade.com/learn/accounts/account-types/international-account/
- eToro API portal: https://api-portal.etoro.com/
- eToro API help: https://www.etoro.com/help/investing-and-trading/does-etoro-offer-an-api/
- Webull EU developer portal: https://developer.webull.eu/apis/llms.txt
- Webull EU expansion: https://www.financemagnates.com/forex/webull-enters-italy-putting-portugal-next-in-line-as-eu-footprint-reaches-four/
- comdirect API access: https://www.comdirect.de/cms/kontakt-zugaenge-api.html
- comdirect API overview: https://www.it-finanzmagazin.de/open-banking-open-brokerage-comdirect-rest-api-103256/
- Consorsbank Trading API: https://developer.consorsbank.de/documentation/docs/intro-to-the-trading-api
- XTB API shutdown: https://www.xtb.com/int/help-center/our-platforms-1/do-you-offer-api-1
- IG trading APIs: https://www.ig.com/en/trading-platforms/trading-apis
- Capital.com API from Germany (review): https://brokerchooser.com/broker-reviews/capitalcom-review/capitalcom-api-algorithmic-trading-from-germany
- NinjaTrader EU launch: https://www.financemagnates.com/forex/with-cfd-brokers-showing-interest-in-futures-ninjatrader-extends-access-for-eu-retail-traders/
- Rithmic vs Tradovate vs CQG fees: https://blog.pickmytrade.io/rithmic-vs-tradovate-vs-cqg-fees-latency-measured-2026/
