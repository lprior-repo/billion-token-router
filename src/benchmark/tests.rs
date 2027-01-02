use super::*;

const NOW: i64 = 1_800_000_000_000;

fn snapshot() -> Benchmarks {
    let mut b = Benchmarks {
        updated: NOW as f64 / 1000.0,
        aa_only: true,
        ..Benchmarks::default()
    };
    b.scores.insert(
        slug(BASELINE_MODEL),
        Some(Score {
            score: 24.0,
            name: "Qwen4 35B A3B (Xhigh)".into(),
            creator: "Alibaba".into(),
            effort: "Xhigh".into(),
        }),
    );
    b
}

#[test]
fn refresh_staleness_and_fallback_boundaries() {
    let day = 86_400.0;
    let now = 1_000.0 * day;
    assert!(!stale(now, now - day - 900.0));
    assert!(stale(now, now - day - 3600.0));
    assert!(!stale(now, now));
    assert!(!fallback_ok(now, now - 7.0 * day));
    assert!(fallback_ok(now, now - 7.0 * day + 1.0));
    assert!(fallback_ok(now, now));
}

#[test]
fn provisional_targets_survive_cache_round_trip_without_aa_scores() -> Result<()> {
    let mut b = snapshot();
    let sonnet = "claude-sonnet-5";
    let coder = "qwen3-coder-next";
    b.scores.insert(slug(coder), None);
    let targets = BTreeSet::from([sonnet.to_owned(), coder.to_owned()]);
    assert!(b.refresh_targets(&targets)?);
    assert_eq!(b.targets(), &targets);
    b.validate(NOW)?;

    let saved: Benchmarks = serde_json::from_slice(&serde_json::to_vec(&b)?)?;
    saved.validate(NOW)?;
    assert_eq!(saved.targets(), &targets);
    assert_eq!(saved.scored_count(), 1);
    assert!(!saved.scores.contains_key(sonnet));
    assert!(saved.scores[coder].is_none());
    for (id, rating) in [(sonnet, 40.0), (coder, 25.0)] {
        assert_eq!(saved.routing_score(id), Some(rating));
        assert!(saved.qualify(id).is_none());
        assert!(saved.worker_score(id).is_none());
        assert!(wanted_targets(&saved, DomainScore::try_from(rating)?, [id]).is_empty());
    }
    for id in [
        "claude-sonnet-5.6",
        "qwen3-coder",
        "qwen3-coder-next:free",
        "anthropic/claude-sonnet-5",
    ] {
        assert_eq!(saved.routing_score(id), None);
    }

    let mut removed = crate::policy::Policy::default();
    removed.temporary_scores = BTreeMap::new();
    saved.validate_with(NOW, &removed)?;
    for id in [sonnet, coder] {
        assert_eq!(saved.routing_score_with(id, &removed), None);
        assert!(
            wanted_targets_with(&saved, DomainScore::try_from(24.0)?, [id], &removed).is_empty()
        );
    }
    Ok(())
}

#[test]
fn measured_or_invalid_aa_rows_block_provisional_routing() -> Result<()> {
    let mut b = snapshot();
    let id = "claude-sonnet-5";
    let targets = BTreeSet::from([id.to_owned()]);
    b.refresh_targets(&targets)?;
    for (score, expected, valid_cache) in [(24.99, Some(24.99), false), (101.0, None, false)] {
        b.scores.insert(
            slug(id),
            Some(Score {
                score,
                name: "Claude Sonnet 5 (Max)".into(),
                creator: "Anthropic".into(),
                effort: "Max".into(),
            }),
        );
        assert_eq!(b.routing_score(id), expected);
        // Verified cache targets must clear the hard floor, and malformed AA
        // rows are invalid. Neither case may use a provisional rating.
        assert_eq!(b.validate(NOW).is_ok(), valid_cache);
        assert!(wanted_targets(&b, DomainScore::try_from(24.0)?, [id]).is_empty());
    }
    assert!(b.refresh_targets(&targets)?);
    assert!(!b.targets().contains(id));
    b.validate(NOW)
}

#[test]
fn explicit_policy_filters_markets_and_verified_aa_beats_overrides() -> Result<()> {
    let mut b = snapshot();
    for (id, score) in [("measured-model", 30.0), ("excluded-model", 50.0)] {
        b.scores.insert(
            slug(id),
            Some(Score {
                score,
                name: id.into(),
                creator: "Lab".into(),
                effort: "Max".into(),
            }),
        );
    }
    let provisional = "provisional-model";
    let mut policy = crate::policy::Policy::default();
    policy.minimum_score = 35.0;
    policy.exclusions = BTreeSet::from(["excluded-model".into()]);
    policy.temporary_scores =
        BTreeMap::from([("measured-model".into(), 99.0), (provisional.into(), 40.0)]);
    assert_eq!(b.routing_score_with("measured-model", &policy), Some(30.0));
    assert_eq!(
        wanted_targets_with(
            &b,
            DomainScore::try_from(24.0)?,
            ["measured-model", "excluded-model", provisional],
            &policy,
        ),
        vec![(
            ModelId::try_from(provisional)?,
            DomainScore::try_from(40.0)?,
        )]
    );
    Ok(())
}

#[test]
fn scored_vision_models_are_not_marketplace_targets() -> Result<()> {
    let mut b = snapshot();
    let id = "example-vision-pro";
    b.scores.insert(
        slug(id),
        Some(Score {
            score: 60.0,
            name: "Example Vision Pro".into(),
            creator: "Example".into(),
            effort: "default".into(),
        }),
    );
    assert!(b.qualify(id).is_some());
    assert!(wanted_targets(&b, DomainScore::try_from(24.0)?, [id]).is_empty());
    Ok(())
}

#[test]
fn exact_release_aliases() {
    assert_eq!(slug("hy4-flash"), "tencent-hy4-flash");
    assert_eq!(slug("devstral-2-123b"), "devstral-2");
    assert_eq!(
        slug("nvidia-nemotron-3-5-lightning-30b-a3b"),
        "nemotron-3-5-lightning"
    );
    assert_eq!(
        slug("nvidia-nemotron-3-super-120b"),
        "nvidia-nemotron-3-super-120b-a12b"
    );
    assert_eq!(slug("google/gemma-4-26b-a4b-it"), "gemma-4-26b-a4b");
}

#[test]
fn supplements_only_exact_missing_scores_and_rediscovers_targets() -> Result<()> {
    let data = serde_json::json!({"initialModels":[
        {"release":{"slug":slug(BASELINE_MODEL)},"name":"Other","modelCreatorName":"Lab","intelligenceIndex":90.0},
        {"release":{"slug":"glm-5"},"intelligenceIndex":null,"progressIndex":300.0},
        {"release":{"slug":"glm-5-1"},"name":"GLM-5.1","creator":{"name":"Z.ai"},"intelligenceIndex":35.0}
    ]});
    let page = format!(
        "self.__next_f.push([1,{}])",
        serde_json::to_string(&data.to_string())?
    );
    let targets = BTreeSet::from(["glm-5".into(), "glm-5.1".into()]);
    let wanted = targets
        .iter()
        .map(|id: &String| slug(id))
        .collect::<BTreeSet<_>>();
    let mut errors = Vec::new();
    let mut fresh = combine(
        Some(snapshot()),
        scores(&page, None),
        Ok(wanted.clone()),
        0.0,
        &mut errors,
    )?;
    assert_eq!(missing_keys(&fresh, wanted, 32), ["glm-5"]);
    let exact = scores(&page, Some("glm-5"))?;
    assert!(exact.is_empty());
    let mut prior = snapshot();
    prior
        .scores
        .insert("glm-5".into(), fresh.scores["glm-5-1"].clone());
    fresh.releases.insert("glm-5".into());
    let (saved, changed) = finish_refresh(Ok(fresh), prior, &targets, NOW, &mut errors)?;
    assert!(changed && errors.is_empty());
    assert_eq!(saved.local_score()?, 24.0);
    assert_eq!(saved.targets, BTreeSet::from(["glm-5.1".into()]));
    assert!(!saved.scores.contains_key("glm-5"));
    Ok(())
}

#[test]
fn api_survives_public_failure_and_invalid_refresh_cannot_renew_cache() -> Result<()> {
    let mut errors = Vec::new();
    let fresh = combine(
        Some(snapshot()),
        Err(anyhow::anyhow!("offline")),
        Err(anyhow::anyhow!("offline")),
        0.0,
        &mut errors,
    )?;
    assert_eq!(errors.len(), 2);
    fresh.validate(NOW)?;
    let targets = BTreeSet::new();
    let incomplete = || Ok(Benchmarks::default());
    let (saved, changed) =
        finish_refresh(incomplete(), fresh, &targets, NOW + 86_400_000, &mut errors)?;
    assert!(!changed);
    assert_eq!(saved.updated, NOW as f64 / 1000.0);
    assert!(
        finish_refresh(
            incomplete(),
            saved,
            &targets,
            NOW + 7 * 86_400_000,
            &mut errors
        )
        .is_err()
    );
    assert!(finish_refresh(incomplete(), snapshot(), &targets, NOW - 1, &mut errors).is_err());
    Ok(())
}
