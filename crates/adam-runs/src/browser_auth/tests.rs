use super::*;
use crate::auth::{Action, Authorizer, Grant};
use axum::{body::Body, http::Request, routing::post};
use http_body_util::BodyExt;
use p256::{ecdsa::SigningKey, pkcs8::EncodePrivateKey};
use tower::ServiceExt;

async fn fixture(invited: bool) -> (tempfile::TempDir, BrowserAuth, jsonwebtoken::EncodingKey) {
    let dir = tempfile::tempdir().unwrap();
    let authorizer = Arc::new(
        JwksAuthorizer::new(
            "https://accounts.google.com".into(),
            "client".into(),
            "https://www.googleapis.com/oauth2/v3/certs".into(),
            if invited {
                vec![Grant {
                    subject: "alice".into(),
                    tenant_id: "tenant".into(),
                    project_id: "project".into(),
                    roles: vec!["reader".into()],
                }]
            } else {
                vec![]
            },
        )
        .unwrap(),
    );
    let signing = SigningKey::from_slice(&[7; 32]).unwrap();
    let point = signing.verifying_key().to_encoded_point(false);
    authorizer.seed_key(serde_json::from_value(json!({"kty":"EC","crv":"P-256","kid":"test","alg":"ES256","x":URL_SAFE_NO_PAD.encode(point.x().unwrap()),"y":URL_SAFE_NO_PAD.encode(point.y().unwrap())})).unwrap()).await;
    let encoding =
        jsonwebtoken::EncodingKey::from_ec_der(signing.to_pkcs8_der().unwrap().as_bytes());
    let auth = BrowserAuth::new(
        dir.path().join("sessions.db"),
        BrowserConfig {
            public_origin: "https://adam.example".into(),
            client_id: "client".into(),
            client_secret: "never-send-to-browser".into(),
        },
        authorizer,
        "a".repeat(32),
    )
    .await
    .unwrap();
    (dir, auth, encoding)
}
fn request(path: &str, value: serde_json::Value, cookie: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", "Bearer aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .header("content-type", "application/json");
    if let Some(cookie) = cookie {
        builder = builder.header("cookie", cookie);
    }
    builder.body(Body::from(value.to_string())).unwrap()
}
fn sign(key: &jsonwebtoken::EncodingKey, nonce: &str, exp: i64) -> String {
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = Some("test".into());
    jsonwebtoken::encode(&header,&json!({"sub":"alice","iss":"https://accounts.google.com","aud":"client","nonce":nonce,"exp":exp}),key).unwrap()
}
async fn login_values(auth: &BrowserAuth) -> (String, String, String) {
    let result = router(auth.clone())
        .oneshot(request("/internal/browser/login", json!({}), None))
        .await
        .unwrap();
    let binding = result.headers()["set-cookie"]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let url = url::Url::parse(result.headers()["location"].to_str().unwrap()).unwrap();
    let values: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
    (binding, values["state"].clone(), values["nonce"].clone())
}
async fn exchange_server(auth: &mut BrowserAuth, token: String) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    auth.token_endpoint = format!("http://{}/token", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/token",
                post(move || {
                    let token = token.clone();
                    async move { Json(json!({"id_token":token})) }
                }),
            ),
        )
        .await
        .unwrap()
    })
}
#[tokio::test]
async fn callback_is_bound_single_use_and_nonce_checked() {
    let (_dir, mut auth, key) = fixture(true).await;
    let (binding, state, nonce) = login_values(&auth).await;
    let server = exchange_server(&mut auth, sign(&key, &nonce, now() + 3600)).await;
    let app = router(auth.clone());
    let body = json!({"code":"code","state":state});
    assert_eq!(
        app.clone()
            .oneshot(request("/internal/browser/callback", body.clone(), None))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let wrong_binding = format!("{LOGIN_COOKIE}={}", random().unwrap());
    assert_eq!(
        app.clone()
            .oneshot(request(
                "/internal/browser/callback",
                body.clone(),
                Some(&wrong_binding)
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let result = app
        .clone()
        .oneshot(request(
            "/internal/browser/callback",
            body.clone(),
            Some(&binding),
        ))
        .await
        .unwrap();
    assert_eq!(result.status(), StatusCode::SEE_OTHER);
    let session_cookie = result
        .headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find(|v| v.starts_with(SESSION_COOKIE))
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    let session_value = session_cookie.split_once('=').unwrap().1;
    let stored = sqlx::query("SELECT session_hash,expires FROM browser_sessions")
        .fetch_one(&auth.pool)
        .await
        .unwrap();
    assert_eq!(stored.get::<String, _>("session_hash"), hash(session_value));
    assert!(stored.get::<i64, _>("expires") <= now() + 3600);
    assert_eq!(
        app.oneshot(request("/internal/browser/callback", body, Some(&binding)))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    server.abort();
    let (binding, state, _nonce) = login_values(&auth).await;
    let server = exchange_server(&mut auth, sign(&key, "wrong", now() + 3600)).await;
    assert_eq!(
        router(auth)
            .oneshot(request(
                "/internal/browser/callback",
                json!({"code":"code","state":state}),
                Some(&binding)
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    server.abort();
}
#[tokio::test]
async fn sessions_enforce_csrf_origin_expiry_and_logout() {
    let (_dir, auth, _key) = fixture(true).await;
    let session = random().unwrap();
    let csrf = random().unwrap();
    let cookie = format!("{SESSION_COOKIE}={session}");
    sqlx::query("INSERT INTO browser_sessions VALUES (?,?,?,?)")
        .bind(hash(&session))
        .bind("alice")
        .bind(&csrf)
        .bind(now() + 600)
        .execute(&auth.pool)
        .await
        .unwrap();
    let app = router(auth.clone());
    let get = json!({"method":"GET"});
    let result = app
        .clone()
        .oneshot(request(
            "/internal/browser/session",
            get.clone(),
            Some(&cookie),
        ))
        .await
        .unwrap();
    assert_eq!(result.status(), StatusCode::OK);
    let value: serde_json::Value =
        serde_json::from_slice(&result.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(value["subject"], "alice");
    assert_eq!(value["csrf_token"], csrf);
    for body in [
        json!({"method":"POST"}),
        json!({"method":"GET","origin":"https://evil.example"}),
        json!({"method":"POST","origin":"https://adam.example","csrf_token":"wrong"}),
    ] {
        assert_eq!(
            app.clone()
                .oneshot(request("/internal/browser/session", body, Some(&cookie)))
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let result = app
        .clone()
        .oneshot(request(
            "/internal/browser/logout",
            json!({"method":"POST","origin":"https://adam.example","csrf_token":csrf}),
            Some(&cookie),
        ))
        .await
        .unwrap();
    assert_eq!(result.status(), StatusCode::OK);
    assert!(
        result.headers()["set-cookie"]
            .to_str()
            .unwrap()
            .contains("Max-Age=0")
    );
    assert_eq!(
        app.oneshot(request("/internal/browser/session", get, Some(&cookie)))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    sqlx::query("INSERT INTO browser_sessions VALUES (?,?,?,?)")
        .bind(hash(&session))
        .bind("alice")
        .bind(&csrf)
        .bind(now() - 1)
        .execute(&auth.pool)
        .await
        .unwrap();
    assert!(
        auth.session(
            &HeaderMap::from_iter([
                (
                    header::AUTHORIZATION,
                    "Bearer aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".parse().unwrap()
                ),
                (header::COOKIE, cookie.parse().unwrap())
            ]),
            &SessionRequest {
                method: "GET".into(),
                origin: None,
                csrf_token: None
            }
        )
        .await
        .is_err()
    );
}
#[tokio::test]
async fn google_tokens_require_invite_nonce_expiry_and_existing_bearer_grants() {
    let (_dir, auth, key) = fixture(true).await;
    let token = sign(&key, "nonce", now() + 600);
    assert_eq!(
        auth.authorizer
            .validate_login(&token, "nonce")
            .await
            .unwrap()
            .0,
        "alice"
    );
    assert!(
        auth.authorizer
            .validate_login(&token, "wrong")
            .await
            .is_err()
    );
    assert!(
        auth.authorizer
            .validate_login(&sign(&key, "nonce", now() - 1), "nonce")
            .await
            .is_err()
    );

    for (iss, aud, azp) in [
        ("https://evil.example", "client", None),
        ("https://accounts.google.com", "other", None),
        ("https://accounts.google.com", "client", Some("other")),
    ] {
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
        header.kid = Some("test".into());
        let invalid = jsonwebtoken::encode(
            &header,
            &json!({"sub":"alice","iss":iss,"aud":aud,"azp":azp,"nonce":"nonce","exp":now()+600}),
            &key,
        )
        .unwrap();
        assert!(
            auth.authorizer
                .validate_login(&invalid, "nonce")
                .await
                .is_err()
        );
    }
    let headers = HeaderMap::from_iter([(
        header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    )]);
    assert!(
        auth.authorizer
            .authorize(&headers, "tenant", "project", Action::Read)
            .await
            .is_ok()
    );
    assert!(
        auth.authorizer
            .authorize(&headers, "tenant", "project", Action::Release)
            .await
            .is_err()
    );
    let (_dir, uninvited, key) = fixture(false).await;
    assert!(
        uninvited
            .authorizer
            .validate_login(&sign(&key, "nonce", now() + 600), "nonce")
            .await
            .is_err()
    );
}
#[tokio::test]
async fn expired_login_does_not_exchange_and_sessions_recheck_invitations() {
    let (_dir, auth, _) = fixture(false).await;
    let (binding, state, _) = login_values(&auth).await;
    sqlx::query("UPDATE browser_logins SET expires=0")
        .execute(&auth.pool)
        .await
        .unwrap();
    assert_eq!(
        router(auth.clone())
            .oneshot(request(
                "/internal/browser/callback",
                json!({"code":"code","state":state}),
                Some(&binding)
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let token = random().unwrap();
    sqlx::query("INSERT INTO browser_sessions VALUES (?,?,?,?)")
        .bind(hash(&token))
        .bind("alice")
        .bind(random().unwrap())
        .bind(now() + 600)
        .execute(&auth.pool)
        .await
        .unwrap();
    assert_eq!(
        router(auth)
            .oneshot(request(
                "/internal/browser/session",
                json!({"method":"GET"}),
                Some(&format!("{SESSION_COOKIE}={token}"))
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn login_admission_is_bounded_and_recovers_after_window() {
    let (_dir, auth, _) = fixture(true).await;
    auth.login_attempts
        .lock()
        .await
        .extend(std::iter::repeat_n(now(), 60));
    let result = router(auth.clone())
        .oneshot(request("/internal/browser/login", json!({}), None))
        .await
        .unwrap();
    assert_eq!(result.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(result.headers()["cache-control"], "no-store");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM browser_logins")
            .fetch_one(&auth.pool)
            .await
            .unwrap(),
        0
    );
    {
        let mut attempts = auth.login_attempts.lock().await;
        attempts.clear();
        attempts.extend(std::iter::repeat_n(now() - 61, 60));
    }
    assert_eq!(
        router(auth)
            .oneshot(request("/internal/browser/login", json!({}), None))
            .await
            .unwrap()
            .status(),
        StatusCode::SEE_OTHER
    );
}

#[tokio::test]
async fn internal_auth_precedes_json_and_errors_do_not_expose_details() {
    let (_dir, auth, _) = fixture(true).await;
    let app = router(auth);
    let result = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/browser/login")
                .header("content-type", "application/json")
                .body(Body::from("bad-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(result.status(), StatusCode::UNAUTHORIZED);
    let result = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/browser/session")
                .header("authorization", "Bearer aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                .header("content-type", "application/json")
                .body(Body::from("bad-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(result.status(), StatusCode::BAD_REQUEST);
    assert_eq!(result.headers()["cache-control"], "no-store");
    let value: serde_json::Value =
        serde_json::from_slice(&result.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(value, json!({"error":"browser authentication failed"}));
}
