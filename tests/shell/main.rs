mod relay;
mod sim;

use sim::*;

fn assert_u64(st: &serde_json::Value, path: &str, expected: u64) {
    assert_eq!(
        st.pointer(path).and_then(serde_json::Value::as_u64),
        Some(expected),
        "{path} mismatch in {st}"
    );
}

#[test]
fn cloud_sse_success() {
    let fixture = fixture(
        "sse",
        (11400, 11000, 11001, 18443),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let sol = fixture.sol_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("gpt-6.2-sol", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::OK);
        assert_eq!(hit.route.as_deref(), Some("surplus/gpt-6.2-sol@s1"));
        assert_eq!(hit.truncated.as_deref(), Some("true"));
        assert_eq!(hit.request_id.as_deref(), Some("req-42"));
        assert!(String::from_utf8_lossy(&hit.body).contains("hi"));
        let trace = request_trace(router, 1).await;
        assert_u64(&trace, "/actual_prompt_tokens", 10);
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/cloud", 1);
        assert_u64(&st, "/ledger/failovers", 0);
        assert_u64(&st, "/ledger/spend", 1);
        assert_u64(&st, "/ledger/overcharges", 0);
        assert_eq!(sol.load(Ordering::SeqCst), 1);
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 0);
        Ok(())
    };
    run_case(fixture, case);
}

async fn status_json_by(router: SocketAddr) -> serde_json::Value {
    let hit = send_request(router, "GET", "/status.json", None, None, &[]).await;
    assert_eq!(hit.status, StatusCode::OK);
    serde_json::from_slice(&hit.body).unwrap()
}

async fn request_trace(router: SocketAddr, id: u64) -> serde_json::Value {
    let path = format!("/diagnostics/requests/{}/{id}", std::process::id());
    let hit = send_request(router, "GET", &path, None, None, &[]).await;
    assert_eq!(hit.status, StatusCode::OK);
    serde_json::from_slice(&hit.body).unwrap()
}

#[test]
fn cloud_503_retries_but_an_unknown_timeout_is_not_replayed() {
    let fixture = fixture(
        "503",
        (11406, 11000, 11001, 18449),
        GpuMode::Fast,
        SurplusMode::Sol503GlmHang,
        true,
        vec![sol_market(), glm_market()],
        Some(Duration::from_secs(5)),
    );
    let router = fixture.router;
    let sol = fixture.sol_hits.clone();
    let glm = fixture.glm_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("gpt-6.2-sol", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::GATEWAY_TIMEOUT);
        assert!(String::from_utf8_lossy(&hit.body).contains("outcome_unknown"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/failovers", 2);
        assert_u64(&st, "/ledger/local", 0);
        assert_u64(&st, "/ledger/cloud", 3);
        assert_u64(&st, "/inflight", 0);
        assert_eq!(sol.load(Ordering::SeqCst), 2);
        assert_eq!(glm.load(Ordering::SeqCst), 1);
        assert_eq!(st["ejected"], serde_json::json!([]));
        assert_eq!(st["recent_failures"][0]["cause"]["Status"], 503);
        let text = send_request(router, "GET", "/status", None, None, &[]).await;
        assert!(
            String::from_utf8_lossy(&text.body)
                .contains("gpt-6.2-sol · HTTP 503 · seller unknown (first choice s1)")
        );
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 0);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn retry_keeps_the_cap_and_can_recover_on_the_same_seller() {
    let fixture = fixture(
        "retry",
        (11412, 11000, 11001, 18455),
        GpuMode::Fast,
        SurplusMode::Recover,
        true,
        vec![market(
            "gpt-6.2-sol",
            53.8,
            &[
                offer("s1", 200_000, 500_000, 20_000, 50_000),
                offer("expensive", 200_000, 500_000, 20_000, 50_001),
            ],
        )],
        None,
    );
    let router = fixture.router;
    run_case(fixture, async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("gpt-6.2-sol", true)),
            &[],
        )
        .await;
        assert_eq!(hit.route.as_deref(), Some("surplus/gpt-6.2-sol@s1"));
        assert!(String::from_utf8_lossy(&hit.body).contains("hi"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/cloud", 2);
        assert_u64(&st, "/ledger/local", 0);
        assert_eq!(st["recent_failures"][0]["seller"], "s1");
        assert_eq!(st["ejected"], serde_json::json!([]));
        Ok(())
    });
}

#[test]
fn sse_error_falls_local() {
    let fixture = fixture(
        "glmsse",
        (11407, 11000, 11001, 18450),
        GpuMode::Fast,
        SurplusMode::SseError,
        true,
        vec![glm_market()],
        None,
    );
    let router = fixture.router;
    let glm = fixture.glm_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("glm-5.4", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::OK);
        assert_eq!(hit.route.as_deref(), Some("local/RTX 5090"));
        assert!(String::from_utf8_lossy(&hit.body).contains("hi"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/failovers", 2);
        assert_u64(&st, "/ledger/local", 1);
        assert_eq!(glm.load(Ordering::SeqCst), 2);
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 1);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn failure_after_first_byte_is_not_replayed() {
    let fixture = fixture(
        "noreplay",
        (11401, 11000, 11001, 18444),
        GpuMode::Fast,
        SurplusMode::VisibleThenError,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let sol = fixture.sol_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("gpt-6.2-sol", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::OK);
        let text = String::from_utf8_lossy(&hit.body);
        assert!(text.contains("hi"));
        assert!(text.contains("boom"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/failovers", 0);
        assert_u64(&st, "/ledger/cloud", 1);
        assert_eq!(sol.load(Ordering::SeqCst), 1);
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 0);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn local_stream_drains_before_cloud_only_cutover() -> turmoil::Result {
    use axum::body::{Body, to_bytes};
    use tower::ServiceExt;

    let f = fixture(
        "cutover",
        (11420, 11000, 11001, 18463),
        GpuMode::Hold(10),
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(60))
        .build();
    sim.client(ROUTER_IP, async move {
        let gpu = gpu_in_router(f.clone());
        let scenario = async move {
            let build = |no_local| {
                app(
                    f.dir.clone(),
                    billion_token_router::net::client().build()?,
                    HyperUpstream,
                    Tuning {
                        no_local,
                        ..f.tuning.clone()
                    },
                    f.books.clone(),
                )
            };
            let post = |model| {
                Request::post("/v1/chat/completions")
                    .header(header::AUTHORIZATION, "Bearer local")
                    .body(Body::from(chat_body(model, true)))
            };
            let (mut old, _, drain) = build(false)?;
            let in_flight = old.as_service().oneshot(post("local")?).await?;
            assert_eq!(in_flight.status(), StatusCode::OK);
            drain.begin();
            let refused = old.oneshot(post("local")?).await?;
            assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(refused.headers()[header::RETRY_AFTER], "1");
            assert!(
                tokio::time::timeout(Duration::from_secs(1), drain.drained())
                    .await
                    .is_err()
            );
            let body = to_bytes(in_flight.into_body(), 4096).await?;
            assert!(String::from_utf8_lossy(&body).contains("[DONE]"));
            drain.drained().await;
            let (mut new, _, _) = build(true)?;
            for (model, status, code) in [
                ("auto", StatusCode::UNAUTHORIZED, "missing_credentials"),
                ("local", StatusCode::BAD_REQUEST, "local_disabled"),
            ] {
                let response = new.as_service().oneshot(post(model)?).await?;
                assert_eq!(response.status(), status);
                assert!(!response.headers().contains_key(header::RETRY_AFTER));
                let body = to_bytes(response.into_body(), 4096).await?;
                let error: serde_json::Value = serde_json::from_slice(&body)?;
                assert_eq!(error["error"]["code"], code);
            }
            assert_eq!(f.gpu_hits.load(Ordering::SeqCst), 1);
            Ok(())
        };
        tokio::select! {
            biased;
            result = gpu => result,
            result = scenario => result,
        }
    });
    sim.run()
}

#[test]
fn cloud_only_rejects_local_routes_without_sending_their_prompts_to_cloud() {
    let mut f = fixture(
        "cloud-only",
        (11418, 11000, 11001, 18461),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    f.tuning.no_local = true;
    let router = f.router;
    let gpu = f.gpu_hits.clone();
    let sol = f.sol_hits.clone();
    run_case(f, async move {
        let models = send_request(router, "GET", "/v1/models", None, None, &[]).await;
        let list: serde_json::Value = serde_json::from_slice(&models.body).unwrap();
        assert_eq!(list["data"].as_array().unwrap().len(), 1);
        assert_eq!(list["data"][0]["id"], "auto");
        for model in list["data"].as_array().unwrap() {
            assert_u64(
                model,
                "/context_window",
                u64::from(ai_deals_core::core::WINDOW),
            );
            assert_u64(
                model,
                "/max_input_tokens",
                u64::from(billion_token_router::plan::CONTEXT_LIMIT),
            );
            assert_u64(
                model,
                "/max_output_tokens",
                u64::from(ai_deals_core::core::REPLY),
            );
        }
        for (path, model, key, status, code) in [
            (
                "/v1/chat/completions",
                "local",
                "test",
                StatusCode::BAD_REQUEST,
                "local_disabled",
            ),
            (
                "/gpu/5090/v1/chat/completions",
                "auto",
                "test",
                StatusCode::BAD_REQUEST,
                "local_disabled",
            ),
            (
                "/gpu/3090/v1/chat/completions",
                "auto",
                "local",
                StatusCode::BAD_REQUEST,
                "local_disabled",
            ),
            (
                "/v1/chat/completions",
                "auto",
                "local",
                StatusCode::UNAUTHORIZED,
                "missing_credentials",
            ),
        ] {
            let hit = send_request(
                router,
                "POST",
                path,
                Some(key),
                Some(&chat_body(model, true)),
                &[],
            )
            .await;
            assert_eq!(hit.status, status);
            let err: serde_json::Value = serde_json::from_slice(&hit.body).unwrap();
            assert_eq!(err["error"]["code"], code);
        }
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("auto", true)),
            &[],
        )
        .await;
        assert_eq!(hit.route.as_deref(), Some("surplus/gpt-6.2-sol@s1"));
        let st = status_json_by(router).await;
        assert_eq!(st["no_local"], true);
        assert_eq!(sol.load(Ordering::SeqCst), 1);
        assert_eq!(gpu.load(Ordering::SeqCst), 0);
        Ok(())
    });
}

#[test]
fn cloud_only_returns_upstream_failure_instead_of_retrying_locally() {
    let mut f = fixture(
        "cloud-fail",
        (11419, 11000, 11001, 18462),
        GpuMode::Fast,
        SurplusMode::Sol503GlmHang,
        true,
        vec![sol_market()],
        None,
    );
    f.tuning.no_local = true;
    let router = f.router;
    let gpu = f.gpu_hits.clone();
    run_case(f, async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("auto", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(String::from_utf8_lossy(&hit.body).contains("capacity"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/cloud", 2);
        assert_u64(&st, "/waiting", 0);
        assert_eq!(gpu.load(Ordering::SeqCst), 0);
        Ok(())
    });
}

#[test]
fn local_lane_bypasses_cloud() {
    let fixture = fixture(
        "lane",
        (11402, 11000, 11001, 18445),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let sol = fixture.sol_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            Some("sk-live-1"),
            Some(&chat_body("local", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::OK);
        assert_eq!(hit.route.as_deref(), Some("local/RTX 5090"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/cloud", 0);
        assert_u64(&st, "/ledger/local", 1);
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 1);
        assert_eq!(sol.load(Ordering::SeqCst), 0);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn gpu_pins_share_the_router_and_session_end_releases_affinity() {
    let fixture = fixture(
        "pins",
        (11417, 11000, 11001, 18460),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    run_case(fixture, async move {
        let headers = [("x-ai-deals-session", "chat")];
        let body = chat_body("auto", true);
        for (path, expected) in [
            ("/gpu/5090/v1/chat/completions", "local/RTX 5090"),
            ("/gpu/3090/v1/chat/completions", "local/RTX 3090"),
            ("/v1/chat/completions", "surplus/gpt-6.2-sol@s1"),
        ] {
            let hit = send_request(router, "POST", path, None, Some(&body), &headers).await;
            assert_eq!(hit.route.as_deref(), Some(expected));
        }
        assert_u64(&status_json_by(router).await, "/sessions", 1);
        let end = send_request(router, "DELETE", "/v1/session", None, None, &headers).await;
        assert_eq!(end.status, StatusCode::NO_CONTENT);
        assert_u64(&status_json_by(router).await, "/sessions", 0);
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&body),
            &headers,
        )
        .await;
        assert_eq!(hit.route.as_deref(), Some("surplus/gpt-6.2-sol@s1"));
        Ok(())
    });
}

#[test]
fn local_requests_queue_behind_all_gpu_slots() {
    let fixture = fixture(
        "queue",
        (11403, 11000, 11001, 18446),
        GpuMode::Hold(6),
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let gpu_hits = fixture.gpu_hits.clone();
    let total_slots = ai_deals_core::domain::Gpu::TOTAL_SLOTS;
    let case = async move {
        let mut tasks = Vec::new();
        for _ in 0..=total_slots {
            tasks.push(tokio::spawn(async move {
                let body = chat_body("local", true);
                send_request(
                    router,
                    "POST",
                    "/v1/chat/completions",
                    Some("sk-live-1"),
                    Some(&body),
                    &[],
                )
                .await
            }));
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
        let st = status_json_by(router).await;
        assert_u64(&st, "/waiting", 1);
        assert_u64(&st, "/ledger/local", total_slots as u64);
        assert_u64(
            &st,
            "/cards/0/busy",
            u64::from(ai_deals_core::domain::Gpu::Rtx5090.slots()),
        );
        assert_u64(
            &st,
            "/cards/1/busy",
            u64::from(ai_deals_core::domain::Gpu::Rtx3090.slots()),
        );
        for task in tasks {
            task.await.unwrap();
        }
        let st = status_json_by(router).await;
        assert_u64(&st, "/waiting", 0);
        assert_u64(&st, "/ledger/local", (total_slots + 1) as u64);
        assert_eq!(gpu_hits.load(Ordering::SeqCst), total_slots + 1);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn disconnect_frees_gpu_slot() {
    let fixture = fixture(
        "disconnect",
        (11404, 11000, 11001, 18447),
        GpuMode::Hold(8),
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let first = tokio::time::timeout(
            Duration::from_secs(2),
            send_request(
                router,
                "POST",
                "/v1/chat/completions",
                Some("sk-live-1"),
                Some(&chat_body("local", true)),
                &[],
            ),
        )
        .await;
        assert!(first.is_err(), "first request should be dropped mid-stream");
        tokio::time::sleep(Duration::from_secs(1)).await;
        let released = status_json_by(router).await;
        assert_u64(&released, "/inflight", 0);
        assert_u64(&released, "/cards/0/busy", 0);
        assert_u64(&released, "/cards/1/busy", 0);
        let second = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            Some("sk-live-1"),
            Some(&chat_body("local", true)),
            &[],
        )
        .await;
        assert_eq!(second.status, StatusCode::OK);
        assert_eq!(second.route.as_deref(), Some("local/RTX 5090"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/local", 2);
        assert_u64(&st, "/waiting", 0);
        assert!(gpu_hits.load(Ordering::SeqCst) >= 1);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn partition_routes_local() {
    let fixture = fixture(
        "partition",
        (11409, 11000, 11001, 18452),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market(), glm_market()],
        Some(Duration::from_secs(5)),
    );
    let router = fixture.router;
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let warm = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("gpt-6.2-sol", true)),
            &[],
        )
        .await;
        assert_eq!(warm.status, StatusCode::OK);
        partition(ROUTER_IP, SURPLUS_IP);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("glm-5.4", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::OK);
        assert_eq!(hit.route.as_deref(), Some("local/RTX 5090"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/failovers", 4);
        assert_u64(&st, "/ledger/local", 1);
        assert_u64(&st, "/ledger/cloud", 5);
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 1);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn ambiguous_timeout_does_not_duplicate_work_locally() {
    latency_timeout(false);
}

#[test]
fn cloud_only_timeout_does_not_resend() {
    latency_timeout(true);
}

fn latency_timeout(no_local: bool) {
    let mut fixture = fixture(
        if no_local { "latency-cloud" } else { "latency" },
        (11410, 11000, 11001, 18453),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        Some(Duration::from_secs(5)),
    );
    fixture.tuning.no_local = no_local;
    let router = fixture.router;
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("gpt-6.2-sol", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::GATEWAY_TIMEOUT);
        assert!(String::from_utf8_lossy(&hit.body).contains("outcome_unknown"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/failovers", 0);
        assert_u64(&st, "/ledger/local", 0);
        assert_u64(&st, "/ledger/cloud", 1);
        assert_u64(&st, "/inflight", 0);
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 0);
        Ok(())
    };
    let mut builder = turmoil::Builder::new();
    builder.tick_duration(Duration::from_secs(1));
    builder.simulation_duration(Duration::from_secs(1200));
    builder.max_message_latency(Duration::from_secs(10));
    builder.min_message_latency(Duration::from_secs(6));
    let mut sim = builder.build();
    let router_fixture = fixture.clone();
    sim.host(ROUTER_IP, move || {
        let fixture = router_fixture.clone();
        async move { tokio::join!(router_host(fixture.clone()), gpu_in_router(fixture)).1 }
    });
    sim.host(SURPLUS_IP, move || {
        let surplus = fixture.surplus;
        let surplus_mode = fixture.surplus_mode;
        let sol = fixture.sol_hits.clone();
        let glm = fixture.glm_hits.clone();
        async move { surplus_listener(surplus, surplus_mode, sol, glm).await }
    });
    sim.client(CLIENT_IP, case);
    sim.run().unwrap();
}

#[test]
fn missing_benchmarks_falls_local() {
    let fixture = fixture(
        "nobooks",
        (11408, 11000, 11001, 18451),
        GpuMode::Fast,
        SurplusMode::NoBooks,
        false,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let case = async move {
        let text = send_request(router, "GET", "/status", None, None, &[]).await;
        assert_eq!(text.status, StatusCode::OK);
        let text = String::from_utf8_lossy(&text.body).to_string();
        assert!(text.contains("Books: never"), "status was: {text}");
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("gpt-6.2-sol", true)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::OK);
        assert_eq!(hit.route.as_deref(), Some("local/RTX 5090"));
        let models = send_request(router, "GET", "/v1/models", None, None, &[]).await;
        assert_eq!(models.status, StatusCode::OK);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn oversized_context_rejected() {
    let fixture = fixture(
        "context",
        (11405, 11000, 11001, 18448),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let sol = fixture.sol_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let request = chat_body("gpt-6.2-sol", true);
        let estimate = ai_deals_core::wire::Body::parse(request.as_bytes())
            .unwrap()
            .estimate_context(request.len())
            .get();
        let limit = billion_token_router::plan::CONTEXT_LIMIT;
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&request),
            &[
                ("x-ai-deals-context", "125953"),
                ("x-ai-deals-client", "rig"),
                ("x-ai-deals-role", "subagent"),
            ],
        )
        .await;
        assert_eq!(hit.status, StatusCode::BAD_REQUEST);
        let response: serde_json::Value = serde_json::from_slice(&hit.body).unwrap();
        assert_eq!(response["error"]["code"], "context_length_exceeded");
        assert!(
            response["error"]["message"]
                .as_str()
                .unwrap()
                .contains("maximum context length")
        );
        let detail = &response["error"]["detail"];
        assert_eq!(detail["context_source"], "header");
        assert_u64(detail, "/context_tokens", 125953);
        assert_u64(detail, "/context_estimate", u64::from(estimate));
        assert_u64(detail, "/context_limit", u64::from(limit));
        assert_u64(detail, "/remaining_context", 0);
        let trace = request_trace(router, 1).await;
        assert_eq!(trace["refusal"], "context");
        assert_u64(&trace, "/context_tokens", 125953);
        assert_u64(&trace, "/context_estimate", u64::from(estimate));
        assert_u64(&trace, "/context_limit", u64::from(limit));
        assert_u64(&trace, "/remaining_context", 0);
        assert_eq!(trace["context_source"], "header");
        assert_eq!(trace["client"], "rig");
        assert_eq!(trace["role"], "subagent");
        assert_eq!(trace["attempts"], serde_json::json!([]));
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 0);
        assert_eq!(sol.load(Ordering::SeqCst), 0);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn invalid_context_header_uses_byte_estimate() {
    let fixture = fixture(
        "context-estimate",
        (11413, 11000, 11001, 18456),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let sol = fixture.sol_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let template = chat_body("gpt-6.2-sol", true);
        let content_len = 125_953 * 3 - (template.len() - 2);
        let body = template.replace("hi", &"x".repeat(content_len));
        assert_eq!(body.len(), 125_953 * 3);
        let estimate = ai_deals_core::wire::Body::parse(body.as_bytes())
            .unwrap()
            .estimate_context(body.len())
            .get();
        assert!(estimate > billion_token_router::plan::CONTEXT_LIMIT);
        let limit = billion_token_router::plan::CONTEXT_LIMIT;
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&body),
            &[
                ("x-ai-deals-context", "invalid"),
                ("x-ai-deals-client", "omp"),
                ("x-ai-deals-role", "primary"),
            ],
        )
        .await;
        assert_eq!(hit.status, StatusCode::BAD_REQUEST);
        let response: serde_json::Value = serde_json::from_slice(&hit.body).unwrap();
        assert_eq!(response["error"]["code"], "context_length_exceeded");
        let detail = &response["error"]["detail"];
        assert_eq!(detail["context_source"], "estimate");
        assert_u64(detail, "/context_tokens", u64::from(estimate));
        assert_u64(detail, "/context_estimate", u64::from(estimate));
        assert_u64(detail, "/context_limit", u64::from(limit));
        assert_u64(
            detail,
            "/remaining_context",
            u64::from(limit.saturating_sub(estimate)),
        );
        let trace = request_trace(router, 1).await;
        assert_eq!(trace["refusal"], "context");
        assert_u64(&trace, "/context_tokens", u64::from(estimate));
        assert_u64(&trace, "/context_estimate", u64::from(estimate));
        assert_u64(&trace, "/context_limit", u64::from(limit));
        assert_u64(
            &trace,
            "/remaining_context",
            u64::from(limit.saturating_sub(estimate)),
        );
        assert_eq!(trace["context_source"], "estimate");
        assert_eq!(trace["client"], "omp");
        assert_eq!(trace["role"], "primary");
        assert_eq!(trace["attempts"], serde_json::json!([]));
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 0);
        assert_eq!(sol.load(Ordering::SeqCst), 0);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn malformed_request_has_no_invented_context_refusal() {
    let fixture = fixture(
        "context-malformed",
        (11414, 11000, 11001, 18457),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![sol_market()],
        None,
    );
    let router = fixture.router;
    let sol = fixture.sol_hits.clone();
    let gpu_hits = fixture.gpu_hits.clone();
    let case = async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some("{"),
            &[("x-ai-deals-context", "125953")],
        )
        .await;
        assert_eq!(hit.status, StatusCode::BAD_REQUEST);
        let body = String::from_utf8_lossy(&hit.body);
        assert!(body.contains("invalid_request_error"));
        assert!(!body.contains("context_length_exceeded"));
        let trace = request_trace(router, 1).await;
        assert!(trace.get("refusal").is_none());
        assert!(trace.get("context_tokens").is_none());
        assert!(trace.get("context_source").is_none());
        assert_eq!(trace["attempts"], serde_json::json!([]));
        assert_eq!(gpu_hits.load(Ordering::SeqCst), 0);
        assert_eq!(sol.load(Ordering::SeqCst), 0);
        Ok(())
    };
    run_case(fixture, case);
}

#[test]
fn non_stream_json_committed_with_spend() {
    let fixture = fixture(
        "glmjson",
        (11411, 11000, 11001, 18454),
        GpuMode::Fast,
        SurplusMode::Normal,
        true,
        vec![glm_market()],
        None,
    );
    let router = fixture.router;
    let glm = fixture.glm_hits.clone();
    let case = async move {
        let hit = send_request(
            router,
            "POST",
            "/v1/chat/completions",
            None,
            Some(&chat_body("glm-5.4", false)),
            &[],
        )
        .await;
        assert_eq!(hit.status, StatusCode::OK);
        assert_eq!(hit.route.as_deref(), Some("surplus/glm-5.4@s2"));
        assert!(String::from_utf8_lossy(&hit.body).contains("hi"));
        let st = status_json_by(router).await;
        assert_u64(&st, "/ledger/cloud", 1);
        assert_u64(&st, "/ledger/spend", 5);
        assert_u64(&st, "/ledger/overcharges", 1);
        assert_eq!(st["ejected"], serde_json::json!([]));
        assert_eq!(st["plan"].as_array().unwrap().len(), 1);
        assert_eq!(glm.load(Ordering::SeqCst), 1);
        Ok(())
    };
    run_case(fixture, case);
}
