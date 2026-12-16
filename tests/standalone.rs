use std::{net::TcpListener, process::Stdio, time::Duration};

use axum::{routing::get, Router};
use reqwest::{header, Client, Response};
use serde_json::{json, Value};

struct ConfigFile(std::path::PathBuf);

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn body(response: Response) -> Value {
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "{status}: {text}");
    serde_json::from_str(&text).unwrap()
}

async fn reachable_url() -> String {
    let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_url = format!("http://{}/", target.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(target, Router::new().route("/", get(|| async { "ok" })))
            .await
            .unwrap();
    });
    target_url
}

struct Standalone {
    child: tokio::process::Child,
    client: Client,
    base: String,
    cookie: String,
}

async fn start_standalone() -> Standalone {
    let config =
        ConfigFile(std::env::temp_dir().join(format!("lighthouse-{}.toml", uuid::Uuid::new_v4())));
    let listen = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listen.local_addr().unwrap();
    std::fs::write(
        &config.0,
        format!(
            "[agent]\nagent_id = 'embedded'\nregion = 'local'\nzone = 'desk'\npoll_secs = 1\n\n[coordinator]\nlisten = '{address}'\nadmin_password = 'test-admin'\ndb_path = ':memory:'\n"
        ),
    ).unwrap();
    drop(listen);
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_lighthouse"))
        .arg("--config")
        .arg(&config.0)
        .arg("standalone")
        .env_remove("LIGHTHOUSE_AGENT_TOKEN")
        .env_remove("LIGHTHOUSE_PEER_TOKEN")
        .env_remove("LIGHTHOUSE_ADVERTISE_URL")
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let base = format!("http://{address}/api/v1");
    let login = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "standalone exited at startup"
            );
            if let Ok(response) = client
                .post(format!("{base}/login"))
                .json(&json!({"password": "test-admin"}))
                .send()
                .await
            {
                break response.error_for_status().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("standalone never listened");
    let cookie = login.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();
    Standalone {
        child,
        client,
        base,
        cookie,
    }
}

#[tokio::test]
async fn fresh_standalone_runs_http_checks_without_agent_credentials() {
    let Standalone {
        mut child,
        client,
        base,
        cookie,
    } = start_standalone().await;
    let target_url = reachable_url().await;
    // Bound but not listening: reserved port, with no server accepting connections.
    let refused = tokio::net::TcpSocket::new_v4().unwrap();
    refused.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let refused_url = format!("http://{}/", refused.local_addr().unwrap());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let inventory = body(
                client
                    .get(format!("{base}/agents"))
                    .header(header::COOKIE, &cookie)
                    .send()
                    .await
                    .unwrap(),
            )
            .await;
            let agents = inventory["agents"].as_array().unwrap();
            assert_eq!(agents.len(), 1, "inventory before any result: {inventory}");
            assert_eq!(agents[0]["agent_id"], "embedded");
            assert_eq!(agents[0]["checks_reporting"], 0);
            if agents[0]["status"] == "up" {
                assert_eq!(agents[0]["embedded_contact"], "reporting");
                break;
            }
            assert_eq!(agents[0]["embedded_contact"], "pending");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("empty assignment refresh should succeed");
    for (name, target) in [("reachable", target_url), ("unreachable", refused_url)] {
        body(client.post(format!("{base}/admin/checks"))
            .header(header::COOKIE, &cookie)
            .json(&json!({"name": name, "type": "http", "target": target, "cron": "*/5 * * * * *", "timeout_secs": 1, "failures_before_down": 1}))
            .send().await.unwrap()).await;
    }
    let mut last = Value::Null;
    let result = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            last = body(client.get(format!("{base}/status")).send().await.unwrap()).await;
            let checks = last["checks"].as_array().unwrap();
            if [("reachable", "up"), ("unreachable", "down")]
                .iter()
                .all(|(name, status)| {
                    checks
                        .iter()
                        .any(|check| check["name"] == *name && check["status"] == *status)
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "expected reachable up and unreachable down: {last}"
    );
    child.kill().await.unwrap();
}

#[tokio::test]
async fn remote_agents_share_placement_but_require_their_own_credentials() {
    let Standalone {
        mut child,
        client,
        base,
        cookie,
    } = start_standalone().await;
    let target = reachable_url().await;
    let feed = format!("{base}/agent/checks?agent_id=remote&poll_secs=10&kinds=http");
    let results = format!("{base}/results");
    for token in [None, Some("invalid-credential")] {
        let reqs = [
            client.get(&feed),
            client.post(&results).json(&json!({"results": []})),
        ];
        for req in reqs {
            let req = match token {
                Some(t) => req.bearer_auth(t),
                None => req,
            };
            assert_eq!(req.send().await.unwrap().status(), 401);
        }
    }

    let mint = body(
        client
            .post(format!("{base}/admin/agent-credentials"))
            .header(header::COOKIE, &cookie)
            .json(&json!({"region": "local", "zone": "remote-zone"}))
            .send()
            .await
            .unwrap(),
    )
    .await;
    let token = mint["token"].as_str().unwrap();
    let mut shared = Value::Null;
    for (name, placement) in [
        ("embedded-only", json!({"zones": ["desk"]})),
        ("remote-only", json!({"zones": ["remote-zone"]})),
        ("both-zones", json!({})),
    ] {
        let check = body(client.post(format!("{base}/admin/checks")).header(header::COOKIE, &cookie)
            .json(&json!({"name": name, "type": "http", "target": target, "cron": "*/5 * * * * *", "timeout_secs": 1, "placement": placement}))
            .send().await.unwrap()).await;
        if name == "both-zones" {
            shared = check["check"]["id"].clone();
        }
    }

    let assignments = body(client.get(&feed).bearer_auth(token).send().await.unwrap()).await;
    let mut names: Vec<_> = assignments["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["both-zones", "remote-only"]);
    assert_eq!(
        client
            .get(format!("{base}/agent/checks?agent_id=embedded"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(client.post(&results).bearer_auth(token).json(&json!({"results":[{
        "check_id": shared, "agent_id": "embedded", "timestamp": chrono::Utc::now(), "latency_ms": 1, "status_code": 200
    }]})).send().await.unwrap().status(), 403);

    let mut last = Value::Null;
    let observed = tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            last = body(client.get(format!("{base}/status")).send().await.unwrap()).await;
            let checks: std::collections::HashMap<_, _> = last["checks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| (c["name"].as_str().unwrap(), c["status"].as_str().unwrap()))
                .collect();
            if checks.get("embedded-only") == Some(&"up") && checks.get("both-zones") == Some(&"up")
            {
                assert_eq!(checks.get("remote-only"), Some(&"unknown"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        observed.is_ok(),
        "embedded assignments with a credentialed remote agent: {last}"
    );
    let inventory = body(
        client
            .get(format!("{base}/agents"))
            .header(header::COOKIE, &cookie)
            .send()
            .await
            .unwrap(),
    )
    .await;
    let agents = inventory["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 2, "{inventory}");
    assert!(agents.iter().all(|a| a["status"] == "up"));
    assert!(agents.iter().any(|a| a["agent_id"] == "remote"
        && a["zone"] == "remote-zone"
        && a["checks_reporting"] == 0));
    assert_eq!(last["agents"][0]["total"], 2);
    assert_eq!(last["agents"][0]["healthy"], 2);
    let tree = body(
        client
            .get(format!("{base}/admin/region-tree"))
            .header(header::COOKIE, &cookie)
            .send()
            .await
            .unwrap(),
    )
    .await;
    let local_check = tree["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "embedded-only")
        .unwrap();
    assert_eq!(
        local_check["state"], "up",
        "remote credentials must not hide the embedded zone: {local_check}"
    );
    let remote_check = assignments["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "remote-only")
        .unwrap();
    let status_code = client
        .get(remote_check["target"].as_str().unwrap())
        .send()
        .await
        .unwrap()
        .status()
        .as_u16();
    let submission = client.post(&results).bearer_auth(token).json(&json!({"results":[{
        "check_id": remote_check["id"], "agent_id": "remote", "timestamp": chrono::Utc::now(), "latency_ms": 1, "status_code": status_code
    }]})).send().await.unwrap();
    assert_eq!(submission.status(), 202);
    let status = body(client.get(format!("{base}/status")).send().await.unwrap()).await;
    let remote_status = status["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "remote-only")
        .unwrap();
    assert_eq!(remote_status["status"], "up", "{remote_status}");
    child.kill().await.unwrap();
}
