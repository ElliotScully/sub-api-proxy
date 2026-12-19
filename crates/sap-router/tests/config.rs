use sap_router::config::Config;

#[test]
fn yaml_defaults_and_validation() {
    let config: Config =
        serde_yaml_ng::from_str("servers:\n  - name: primary\n    base_url: http://127.0.0.1:8318\n").unwrap();
    config.validate().unwrap();
    assert_eq!(config.listen.to_string(), "127.0.0.1:8317");
    assert_eq!(config.probe_interval_ms, 1000);
    assert_eq!(config.probe_timeout_ms, 1500);
    assert_eq!(config.down_after_failures, 2);
    assert_eq!(config.stable_secs, 30);
    assert_eq!(config.connect_timeout_ms, 1000);
    assert!(!config.client_host.is_empty());
    for invalid in [
        "https://example.invalid",
        "http://user:secret@localhost",
        "http://localhost/prefix",
        "http://localhost?key=secret",
        "file:///tmp/server",
    ] {
        let mut config = config.clone();
        config.servers[0].base_url = invalid.into();
        assert!(config.validate().is_err());
    }
    let mut invalid = config.clone();
    invalid.servers.push(invalid.servers[0].clone());
    assert!(invalid.validate().is_err());
    invalid = config.clone();
    invalid.probe_interval_ms = 0;
    assert!(invalid.validate().is_err());
    invalid = config;
    invalid.client_host = "bad\r\nheader".into();
    assert!(invalid.validate().is_err());
    assert!(Config::default().validate().is_err());
    assert!(serde_yaml_ng::from_str::<Config>("typo: true").is_err());
}

#[test]
fn oauth_dashboard_origins_are_valid_and_unambiguous() {
    let config: Config = serde_yaml_ng::from_str("servers:\n  - name: primary\n    base_url: http://127.0.0.1:8318\n    oauth_origins: [https://proxy.example.test]\n  - name: backup\n    base_url: http://127.0.0.1:8319\n").unwrap();
    config.validate().unwrap();
    for invalid in [
        "file:///tmp/proxy",
        "https://user:secret@proxy.example.test",
        "https://proxy.example.test/path",
        "https://proxy.example.test?key=secret",
        "https://proxy.example.test/#fragment",
    ] {
        let mut config = config.clone();
        config.servers[0].oauth_origins = vec![invalid.into()];
        assert!(config.validate().is_err());
    }
    let mut ambiguous = config;
    ambiguous.servers[1].oauth_origins = vec!["https://proxy.example.test".into()];
    assert!(ambiguous.validate().is_err());
}

#[test]
fn andy_lend_is_off_by_default_and_validated_when_on() {
    let base = "servers:\n  - name: primary\n    base_url: http://127.0.0.1:8318\n";
    let config: Config = serde_yaml_ng::from_str(base).unwrap();
    assert!(!config.andy_lend.enabled);
    assert_eq!(config.andy_lend.max_requests_per_minute, 500);
    // Off needs no credentials source.
    config.validate().unwrap();

    let on = |extra: &str| serde_yaml_ng::from_str::<Config>(&format!("{base}andy_lend:\n  enabled: true\n{extra}"));
    on("  credentials_file: /secure/andy-lend/credentials\n")
        .unwrap()
        .validate()
        .unwrap();
    // Exactly one source, and a budget the edge's 600 a minute allows.
    assert!(on("").unwrap().validate().is_err());
    assert!(
        on("  credentials_file: /a\n  credentials_keychain: io.sub-api-proxy.andy-lend\n")
            .unwrap()
            .validate()
            .is_err()
    );
    for limit in [0, 601] {
        assert!(
            on(&format!("  credentials_file: /a\n  max_requests_per_minute: {limit}\n"))
                .unwrap()
                .validate()
                .is_err()
        );
    }
    let keychain = on("  credentials_keychain: io.sub-api-proxy.andy-lend\n").unwrap();
    assert_eq!(keychain.validate().is_ok(), cfg!(target_os = "macos"));
    assert!(
        on("  credentials_keychain: \"bad name\"\n")
            .unwrap()
            .validate()
            .is_err()
    );
    assert!(on("  token: andy_lend_x\n").is_err(), "unknown keys are refused");
}
