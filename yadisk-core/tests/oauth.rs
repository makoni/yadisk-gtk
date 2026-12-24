use serde_json::json;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};
use yadisk_core::OAuthClient;

#[test]
fn authorize_url_includes_required_params() {
    let client = OAuthClient::with_base_url("https://oauth.example", "client-id", "secret")
        .expect("client should build");
    let url = client
        .authorize_url(
            "http://localhost/callback",
            Some("disk:read"),
            Some("state-1"),
        )
        .expect("url should build");

    let query = url.query().unwrap_or_default();
    assert!(query.contains("response_type=code"));
    assert!(query.contains("client_id=client-id"));
    assert!(query.contains("redirect_uri=http%3A%2F%2Flocalhost%2Fcallback"));
    assert!(query.contains("scope=disk%3Aread"));
    assert!(query.contains("state=state-1"));
}

#[tokio::test]
async fn exchange_code_posts_form_data() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=authorization_code"))
        .and(body_string_contains("code=auth-code"))
        .and(body_string_contains("client_id=client-id"))
        .and(body_string_contains("client_secret=secret"))
        .and(body_string_contains(
            "redirect_uri=http%3A%2F%2Flocalhost%2Fcallback",
        ))
        .and(body_string_contains("code_verifier=verifier-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "token",
            "token_type": "bearer",
            "expires_in": 3600,
            "refresh_token": "refresh",
            "scope": "disk:read"
        })))
        .mount(&server)
        .await;

    let client = OAuthClient::with_base_url(&server.uri(), "client-id", "secret").unwrap();
    let token = client
        .exchange_code(
            "auth-code",
            Some("http://localhost/callback"),
            Some("verifier-1"),
        )
        .await
        .unwrap();

    assert_eq!(token.access_token, "token");
    assert_eq!(token.token_type, "bearer");
    assert_eq!(token.expires_in, Some(3600));
}

#[tokio::test]
async fn refresh_token_posts_form_data() {
    let server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/token"))
        .and(body_string_contains("grant_type=refresh_token"))
        .and(body_string_contains("refresh_token=refresh-1"))
        .and(body_string_contains("client_id=client-id"))
        .and(body_string_contains("client_secret=secret"))
        .and(body_string_contains("scope=disk%3Aread+disk%3Awrite"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "new-token",
            "token_type": "bearer",
            "expires_in": 3600,
            "refresh_token": "refresh-2",
            "scope": "disk:read disk:write"
        })))
        .mount(&server)
        .await;

    let client = OAuthClient::with_base_url(&server.uri(), "client-id", "secret").unwrap();
    let token = client
        .refresh_token("refresh-1", Some("disk:read disk:write"))
        .await
        .unwrap();

    assert_eq!(token.access_token, "new-token");
    assert_eq!(token.refresh_token.as_deref(), Some("refresh-2"));
}

#[test]
fn oauth_token_debug_redacts_credentials() {
    let token = yadisk_core::OAuthToken {
        access_token: "super-secret-access-token".to_string(),
        token_type: "bearer".to_string(),
        expires_in: Some(3600),
        refresh_token: Some("super-secret-refresh-token".to_string()),
        scope: Some("disk:read".to_string()),
    };
    let debug_output = format!("{token:?}");
    assert!(
        !debug_output.contains("super-secret"),
        "Debug output must not contain actual tokens"
    );
    assert!(debug_output.contains("REDACTED"));
    assert!(debug_output.contains("bearer"));
    assert!(debug_output.contains("disk:read"));
}

#[tokio::test]
async fn application_without_a_secret_does_not_send_one() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "token",
            "token_type": "bearer"
        })))
        .mount(&server)
        .await;
    let client = OAuthClient::public_with_base_url(&server.uri(), "client-id").unwrap();
    client
        .exchange_code("code", None, Some("verifier"))
        .await
        .unwrap();
    client.refresh_token("refresh", None).await.unwrap();
    for request in server.received_requests().await.unwrap() {
        let body = String::from_utf8(request.body).unwrap();
        assert!(body.contains("client_id=client-id"));
        assert!(!body.contains("client_secret"));
    }
}
