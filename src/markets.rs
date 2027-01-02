use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use billion_token_router::{
    FREE_GLM, MART, MART_INPUT_MICRO, MART_OUTPUT_MICRO, valid, valid_text_model,
};
use billion_token_router::{
    benchmark::{chunks, table},
    net::get,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeSet, str::FromStr};

pub const SI: &str = "https://api.surplusintelligence.ai/api/markets";
const HARBOR: &str = "https://tokenharbor.ai/models";
const KIMI: &str = "moonshotai/kimi-k3.1-pro";
const KIMI_PAGE: &str = "https://build.nvidia.com/moonshotai/kimi-k3_1-pro";
pub use billion_token_router::UNUSED;
pub const FEEDS: [(&str, &str); 8] = [
    ("surplus", SI),
    ("unused", UNUSED),
    ("openrouter", "https://openrouter.ai/api/v1/models"),
    ("deals-mart", "https://api.martllm.com/v1/models"),
    ("deals-pool", "https://aisurplus.io/portal-api/markets"),
    ("deals-hub", "https://aihubmix.com/models/free"),
    ("deals-harbor", HARBOR),
    ("deals-nim", "https://integrate.api.nvidia.com/v1/models"),
];

#[derive(Debug, Clone, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Price(BigDecimal);
impl Price {
    fn parse(value: &Value, scale: i64) -> Option<Self> {
        let raw = match value {
            Value::Number(n) => n.as_str(),
            Value::String(s) => s,
            _ => return None,
        };
        if raw.len() > 48 {
            return None;
        }
        let number = BigDecimal::from_str(raw).ok()?;
        let places = number.fractional_digit_count();
        if !(-30..=40).contains(&places) || number < 0 {
            return None;
        }
        Some(Self(
            (number * BigDecimal::new(1.into(), scale)).normalized(),
        ))
    }
    pub fn micros(&self) -> Option<u64> {
        use bigdecimal::ToPrimitive;
        (&self.0 * 1_000_000u64)
            .with_scale_round(0, bigdecimal::RoundingMode::Ceiling)
            .to_u64()
    }
    pub fn affordable(&self) -> bool {
        self.0 <= BigDecimal::new(ai_deals_core::domain::CAP.get().into(), 6)
    }
    pub fn dropped(&self, old: &Self) -> bool {
        old.0 > 0 && &self.0 * 4 <= &old.0 * 3
    }
}
impl std::fmt::Display for Price {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "${}", self.0.to_plain_string())
    }
}

#[derive(Serialize, Deserialize)]
pub struct Quote {
    pub identity: String,
    pub price: Price,
    pub route: String,
    pub url: String,
}
#[derive(Default)]
pub struct Listings {
    pub books: BTreeSet<String>,
    pub text: BTreeSet<String>,
    pub offers: Vec<(String, Quote)>,
}
fn valid_id(id: &str) -> bool {
    let bare = id
        .strip_suffix(":free")
        .or_else(|| id.strip_suffix(":tee"))
        .map_or(id, |s| s);
    bare.split_once('/')
        .map_or_else(|| valid(bare), |(a, b)| valid(a) && valid(b))
}
impl Listings {
    fn add(&mut self, id: &str, identity: &str, price: Price, route: &str, url: String) {
        if price.affordable() && valid_id(id) {
            self.offers.push((
                id.into(),
                Quote {
                    identity: identity.into(),
                    price,
                    route: route.into(),
                    url,
                },
            ));
        }
    }
}
fn rows<'a>(data: &'a Value, field: &str) -> Result<&'a [Value]> {
    let list = data[field].as_array().context("missing catalog")?;
    ensure!(!list.is_empty(), "empty catalog");
    Ok(list)
}
fn fresh(ms: i64, now: i64) -> bool {
    (-60_000..=1_200_000).contains(&now.saturating_sub(ms))
}
fn surplus(data: &Value, out: &mut Listings) -> Result<()> {
    for row in rows(data, "markets")? {
        let Some(id) = row["model"].as_str().filter(|s| valid_text_model(s)) else {
            continue;
        };
        if !row["media_unit"].is_null() {
            continue;
        }
        out.text.insert(id.into());
        let providers = row["providers"].as_array().into_iter().flatten();
        if std::iter::once(row).chain(providers).any(|r| {
            r["best_output_per_1m"]
                .as_u64()
                .is_some_and(|p| p <= 100_000)
        }) {
            out.books.insert(id.into());
        }
    }
    Ok(())
}

fn available(o: &Value) -> bool {
    o["available"] == true
        && o["healthy"] == true
        && o["pricing_mode"] == "per_token"
        && (o["cap_remaining"].is_null() || o["cap_remaining"].as_f64().is_some_and(|n| n > 0.0))
}

fn order_book<'a>(id: &str, data: &'a Value, now: i64) -> Result<(i64, &'a [Value])> {
    let ms = data["book_as_of"]
        .as_i64()
        .context("missing book timestamp")?;
    ensure!(
        data["model"] == id && fresh(ms, now),
        "stale or mismatched book"
    );
    Ok((ms, data["offers"].as_array().context("missing offers")?))
}

pub fn book(id: &str, page: &str, now: i64) -> Result<Option<Quote>> {
    let data: Value = serde_json::from_str(page)?;
    let (_, offers) = order_book(id, &data, now)?;
    let best = offers
        .iter()
        .filter(|o| available(o))
        .filter_map(|o| {
            Some((
                Price::parse(&o["effective_output_per_1m"], 6)?,
                o,
                o["provider"].as_str()?.trim(),
            ))
        })
        .filter(|(_, _, provider)| !provider.is_empty())
        .min_by(|a, b| a.0.cmp(&b.0));
    let Some((price, o, provider)) = best else {
        return Ok(None);
    };
    let trust = if o["trusted"] == true {
        "trusted"
    } else {
        "not marked trusted"
    };
    let label: String = provider
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || " .-_".contains(*c))
        .take(48)
        .collect();
    Ok(Some(Quote {
        identity: id.into(),
        price,
        route: format!("{label} ({trust}); quote, not a cap"),
        url: format!("https://www.surplusintelligence.ai/markets/{id}"),
    }))
}

fn catalog_row<'a>(row: &'a Value, mart: bool, today: &str) -> Option<(&'a str, Price)> {
    let id = row["id"].as_str()?;
    if row["expiration_date"].as_str().is_some_and(|d| d <= today) {
        return None;
    }
    if !row["architecture"]["output_modalities"]
        .as_array()
        .is_some_and(|v| v.iter().any(|s| s == "text"))
    {
        return None;
    }
    let p = &row["pricing"];
    if mart {
        if row["available"] != true
            || row["supports_tools"] != true
            || p["price_basis"] != "offers_now"
            || p["unit"] != "1M tokens"
        {
            return None;
        }
        if id == MART
            && (Price::parse(&p["input_usd"], 0)
                .and_then(|p| p.micros())
                .is_none_or(|v| v > MART_INPUT_MICRO)
                || Price::parse(&p["output_usd"], 0)
                    .and_then(|p| p.micros())
                    .is_none_or(|v| v > MART_OUTPUT_MICRO))
        {
            return None;
        }
        Some((id, Price::parse(&p["output_usd"], 0)?))
    } else {
        let price = Price::parse(&p["completion"], -6)?;
        if id == FREE_GLM
            && (price.micros() != Some(0)
                || Price::parse(&p["prompt"], -6).and_then(|p| p.micros()) != Some(0)
                || !row["supported_parameters"]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|s| s == "tools")))
        {
            return None;
        }
        Some((id, price))
    }
}
fn catalog(data: &Value, mart: bool, out: &mut Listings, now: DateTime<Utc>) -> Result<()> {
    let today = now.date_naive().to_string();
    for row in rows(data, "data")? {
        let Some((id, price)) = catalog_row(row, mart, &today) else {
            continue;
        };
        if mart {
            out.add(
                id,
                id,
                price,
                "market ask; unverified sellers possible",
                format!("https://martllm.com/models/{id}"),
            );
        } else {
            let note = if id.ends_with(":free") {
                "free tier, limits apply"
            } else {
                "catalog quote"
            };
            out.add(id, id, price, note, format!("https://openrouter.ai/{id}"));
        }
    }
    Ok(())
}
fn pooled(data: &Value, out: &mut Listings, now: i64) -> Result<()> {
    let generated = DateTime::parse_from_rfc3339(
        data["generated_at"]
            .as_str()
            .context("missing pool timestamp")?,
    )?;
    ensure!(fresh(generated.timestamp_millis(), now), "stale pool");
    for row in rows(data, "markets")? {
        let Some(id) = row["id"].as_str() else {
            continue;
        };
        if row["listed"] != true || row["status"] != "serving" {
            continue;
        }
        let value = &row["price_per_1m"]["output"];
        let price = if row["free"] == true && value.is_null() {
            Some(Price(0.into()))
        } else {
            Price::parse(value, 0)
        };
        if let Some(price) = price {
            out.add(
                id,
                id,
                price,
                "pooled rate",
                format!("https://aisurplus.io/markets#{id}"),
            );
        }
    }
    Ok(())
}
fn hub(page: &str, out: &mut Listings) -> Result<()> {
    let ids: BTreeSet<_> = page
        .split("href=\"/model/")
        .skip(1)
        .filter_map(|s| s.split_once('"'))
        .map(|(s, _)| s)
        .filter(|s| valid(s) && s.ends_with("-free"))
        .collect();
    ensure!(!ids.is_empty(), "missing free catalog");
    for id in ids {
        let identity = id.trim_start_matches("coding-").trim_end_matches("-free");
        out.add(
            id,
            identity,
            Price(0.into()),
            "trial; daily quota after $1 top-up",
            format!("https://aihubmix.com/model/{id}"),
        );
    }
    Ok(())
}
fn harbor(page: &str, out: &mut Listings, now: DateTime<Utc>) -> Result<()> {
    let data = chunks(page)?;
    for field in ["\"rows\":", "\"otherRows\":", "\"freeRows\":"] {
        for row in table(&data, field)? {
            let Some(id) = row["surface"].as_str() else {
                continue;
            };
            if row["availableAt"]
                .as_str()
                .is_some_and(|s| !DateTime::parse_from_rfc3339(s).is_ok_and(|t| t <= now))
                || row["freeUntil"]
                    .as_str()
                    .is_some_and(|s| !DateTime::parse_from_rfc3339(s).is_ok_and(|t| t > now))
            {
                continue;
            }
            let note = if row["isFree"] == true {
                "free quota; data sharing"
            } else {
                "catalog quote"
            };
            if let Some(price) = Price::parse(&row["priceOut"], 0) {
                out.add(id, id, price, note, HARBOR.into());
            }
        }
    }
    Ok(())
}
pub async fn fetch(http: &reqwest::Client, source: &str, url: &str) -> Result<Listings> {
    if source == "unused" {
        return Ok(Listings {
            text: billion_token_router::heartbeat::unused_text(http, url).await?,
            ..Listings::default()
        });
    }
    let page = get(http, url).await?;
    let now = Utc::now();
    let mut out = Listings::default();
    match source {
        "deals-hub" => hub(str::from_utf8(&page)?, &mut out)?,
        "deals-harbor" => harbor(str::from_utf8(&page)?, &mut out, now)?,
        "deals-pool" => pooled(
            &serde_json::from_slice(&page)?,
            &mut out,
            now.timestamp_millis(),
        )?,
        "surplus" => surplus(&serde_json::from_slice(&page)?, &mut out)?,
        "deals-nim" => {
            let data: Value = serde_json::from_slice(&page)?;
            if rows(&data, "data")?.iter().any(|m| m["id"] == KIMI)
                && str::from_utf8(&get(http, KIMI_PAGE).await?)?.contains(">Free Endpoint</")
            {
                out.add(
                    KIMI,
                    KIMI,
                    Price(0.into()),
                    "NVIDIA trial only; no confidential data",
                    KIMI_PAGE.into(),
                );
            }
        }
        "openrouter" | "deals-mart" => catalog(
            &serde_json::from_slice(&page)?,
            source == "deals-mart",
            &mut out,
            now,
        )?,
        _ => anyhow::bail!("unknown market"),
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn output_budget_is_inclusive_and_exact() -> Result<()> {
        for (price, expected) in [
            ("0", true),
            ("0.0001", true),
            ("0.01", true),
            ("0.049999", true),
            ("0.05", true),
            ("0.050000000000000001", false),
            ("0.06", false),
            ("-1", false),
        ] {
            let value: Value = serde_json::from_str(price)?;
            assert_eq!(
                Price::parse(&value, 0).is_some_and(|p| p.affordable()),
                expected
            );
        }
        let at_limit = Price::parse(&json!(50000), 6).context("missing SI quote")?;
        assert_eq!(at_limit.to_string(), "$0.05");
        assert_eq!(
            Some(&at_limit),
            Price::parse(&json!("0.00000005"), -6).as_ref()
        );
        assert!(!at_limit.dropped(&at_limit));
        assert!(Price::parse(&json!("0.015"), 0).is_some_and(|p| p.dropped(&at_limit)));
        Ok(())
    }

    #[test]
    fn verifies_live_book_before_notifying() -> Result<()> {
        let offer = json!({"available":true,"healthy":true,"pricing_mode":"per_token","effective_output_per_1m":46833,"provider":"p"});
        let mut data = json!({"model":"deepseek-v4.1-flash-1214","book_as_of":2000000,"offers":[offer,offer,offer,offer]});
        for (i, field) in ["healthy", "available", "cap_remaining"].iter().enumerate() {
            data["offers"][i]["effective_output_per_1m"] = json!(1);
            data["offers"][i][*field] = if i == 2 { json!(0) } else { json!(false) };
        }
        data["offers"].as_array_mut().context("offers")?.push(json!({"healthy":true,"available":true,"pricing_mode":"per_token","effective_output_per_1m":1}));
        let id = "deepseek-v4.1-flash-1214";
        let text = data.to_string();
        assert_eq!(
            book(id, &text, 2000000)?
                .context("expected matched quote")?
                .price
                .to_string(),
            "$0.046833"
        );
        assert!(book(id, &text, 3200001).is_err());
        assert!(book("deepseek-v4.1-flash", &text, 2000000).is_err());
        Ok(())
    }

    #[test]
    fn supplemental_quotes_require_both_prices_and_tool_support() -> Result<()> {
        for (mart, model, input, output) in
            [(true, MART, "0.0002", "0.001"), (false, FREE_GLM, "0", "0")]
        {
            let row = json!({"id":model,"available":true,"supports_tools":true,"supported_parameters":["tools"],
                "architecture":{"output_modalities":["text"]},"pricing":{"price_basis":"offers_now","unit":"1M tokens",
                "input_usd":input,"output_usd":output,"prompt":input,"completion":output}});
            let mut data = json!({"data":[row,row,row,row]});
            data["data"][1]["pricing"][if mart { "input_usd" } else { "prompt" }] =
                json!("0.000200000001");
            data["data"][2]["pricing"][if mart { "output_usd" } else { "completion" }] =
                json!("0.00100000001");
            data["data"][3]["supports_tools"] = json!(false);
            data["data"][3]["supported_parameters"] = json!([]);
            let mut out = Listings::default();
            catalog(&data, mart, &mut out, Utc::now())?;
            assert_eq!(out.offers.len(), 1);
            assert_eq!(
                out.offers[0].1.price.micros(),
                Some(if mart { 1000 } else { 0 })
            );
        }
        Ok(())
    }

    #[test]
    fn mart_ignores_history_and_nonservable_offers() -> Result<()> {
        let row = json!({"id":"z-ai/glm-5.4","architecture":{"output_modalities":["text"]},"available":true,"supports_tools":true,"pricing":{"unit":"1M tokens","price_basis":"offers_now","output_usd":0.02}});
        let mut data = json!({"data":[row,row,row]});
        data["data"][0]["available"] = json!(false);
        data["data"][1]["pricing"]["price_basis"] = json!("paid_7d");
        data["data"][2]["id"] = json!("deepseek/deepseek-v4.1-flash-1214");
        let mut out = Listings::default();
        catalog(&data, true, &mut out, Utc::now())?;
        let ids: Vec<_> = out.offers.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["deepseek/deepseek-v4.1-flash-1214"]);
        Ok(())
    }

    #[test]
    fn catalog_expiry_is_inclusive_on_today() -> Result<()> {
        let now = Utc::now();
        let today = now.date_naive().to_string();
        let row = |expiration: Option<String>| {
            json!({"id":"z-ai/glm-5.4",
                "architecture":{"output_modalities":["text"]},
                "pricing":{"completion":0.01},
                "expiration_date": expiration})
        };
        assert!(catalog_row(&row(Some(today.clone())), false, &today).is_none());
        assert!(
            catalog_row(
                &row(Some(
                    (now + chrono::Duration::days(1)).date_naive().to_string()
                )),
                false,
                &today
            )
            .is_some()
        );
        assert!(
            catalog_row(
                &row(Some(
                    (now - chrono::Duration::days(1)).date_naive().to_string()
                )),
                false,
                &today
            )
            .is_none()
        );
        let data = json!({"data":[row(Some(today))]});
        let mut out = Listings::default();
        catalog(&data, false, &mut out, now)?;
        assert!(out.offers.is_empty());
        Ok(())
    }

    #[test]
    fn pool_freshness_window_boundaries() {
        let now = 2_000_000_000_000i64;
        assert!(fresh(now - 1_200_000, now));
        assert!(!fresh(now - 1_200_001, now));
        assert!(fresh(now + 60_000, now));
        assert!(!fresh(now + 60_001, now));
    }
}
