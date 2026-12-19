#![no_main]
use ai_deals_core::{
    book::{Heartbeat, Market, Speeds, speeds},
    domain::{CAP, Millis, ModelId, Score},
};
use libfuzzer_sys::fuzz_target;

const NOW: i64 = 1_000_000_000;
const MODELS: [&str; 3] = ["glm-5.4", "deepseek-v4.1-flash-1214", "gpt-6-luna"];

fuzz_target!(|data| {
    let now = Millis::new(NOW);
    let score = Score::try_from(50.0).unwrap();
    let market = MODELS
        .iter()
        .filter_map(|m| ModelId::try_from(*m).ok())
        .filter_map(|m| Market::parse(m, score, data, &Speeds::new(), now).ok())
        .next();

    if let Some(market) = &market {
        for seller in &market.sellers {
            assert!(!seller.exposure.admits(seller.floor));
            assert!(
                seller.output <= CAP,
                "seller output {} exceeds CAP {}",
                seller.output.get(),
                CAP.get()
            );
        }
        if let Some(open) = market.route(|_| false, None) {
            assert!(
                open.output <= CAP,
                "route output {} exceeds CAP {}",
                open.output.get(),
                CAP.get()
            );
            assert!(open.sellers.len() <= 8);
            for pick in &open.sellers {
                let seller = market
                    .sellers
                    .iter()
                    .find(|s| s.id == pick.id)
                    .expect("route picked an unlisted seller");
                assert_eq!(seller.input, pick.input);
                assert!(seller.floor >= open.floor);
                assert!(!seller.exposure.admits(open.floor));
            }
            if let Some(first) = market.sellers.first() {
                let pinned = market
                    .route(|_| false, Some(&first.id))
                    .expect("affinity route missing");
                assert!(pinned.output <= CAP);
                assert_eq!(pinned.sellers.len(), open.sellers.len());
                assert_eq!(pinned.sellers[0].id, first.id, "affinity seller must lead");
            }
        } else {
            assert!(market.sellers.is_empty() || market.route(|_| true, None).is_none());
        }
        assert!(
            market.route(|_| true, None).is_none(),
            "fully blocked market must not route"
        );
        let beat = Heartbeat::new(now, Score::try_from(1.0).unwrap(), vec![market.clone()]);
        for candidate in beat.candidates(now) {
            if let Some(route) = candidate.route(|_| false, None) {
                assert!(route.output <= CAP);
            }
        }
    }

    if let Ok(map) = speeds(data) {
        for (_, tps) in &map {
            assert!(
                tps.tenths() < 10_000_000,
                "tps tenths unbounded: {}",
                tps.tenths()
            );
        }
    }
});
