use serde_json::json;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};
use yadisk_core::{ApiErrorClass, OperationStatus, ResourceType, YadiskClient};

#[tokio::test]
async fn get_disk_info_includes_oauth_header() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "total_space": 1024,
            "used_space": 256,
            "trash_size": 0,
            "is_paid": false,
            "user": {"uid": 42, "login": "somebody"}
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let info = client.get_disk_info().await.unwrap();

    assert_eq!(info.total_space, 1024);
    assert_eq!(info.used_space, 256);
    assert!(!info.is_paid);
    assert_eq!(info.user.unwrap().uid.as_deref(), Some("42"));
}

#[tokio::test]
async fn get_resource_encodes_path() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs/Hello World.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "path": "/Docs/Hello World.txt",
            "name": "Hello World.txt",
            "type": "file",
            "size": 12,
            "modified": "2024-01-01T00:00:00Z",
            "resource_id": "rid-1",
            "md5": "deadbeef"
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let resource = client.get_resource("/Docs/Hello World.txt").await.unwrap();

    assert_eq!(resource.resource_type, ResourceType::File);
    assert_eq!(resource.size, Some(12));
    assert_eq!(resource.resource_id.as_deref(), Some("rid-1"));
    assert_eq!(resource.md5.as_deref(), Some("deadbeef"));
}

#[tokio::test]
async fn get_download_link_returns_href() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/resources/download"))
        .and(query_param("path", "/Docs/Hello.txt"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "href": "https://download.example/hello.txt",
            "method": "GET",
            "templated": false
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let link = client.get_download_link("/Docs/Hello.txt").await.unwrap();

    assert_eq!(link.href.as_str(), "https://download.example/hello.txt");
    assert_eq!(link.method, "GET");
}

#[tokio::test]
async fn get_upload_link_sends_overwrite_flag() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/resources/upload"))
        .and(query_param("path", "/Docs/Hello.txt"))
        .and(query_param("overwrite", "true"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "href": "https://upload.example/hello.txt",
            "method": "PUT",
            "templated": false
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let link = client
        .get_upload_link("/Docs/Hello.txt", true)
        .await
        .unwrap();

    assert_eq!(link.href.as_str(), "https://upload.example/hello.txt");
    assert_eq!(link.method, "PUT");
}

#[tokio::test]
async fn list_directory_returns_embedded_items() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs"))
        .and(query_param("limit", "2"))
        .and(query_param("offset", "0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_embedded": {
                "limit": 2,
                "offset": 0,
                "total": 4,
                "items": [
                    {
                        "path": "/Docs/A.txt",
                        "name": "A.txt",
                        "type": "file",
                        "size": 1
                    },
                    {
                        "path": "/Docs/B",
                        "name": "B",
                        "type": "dir"
                    }
                ]
            }
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let list = client
        .list_directory("/Docs", Some(2), Some(0))
        .await
        .unwrap();

    assert_eq!(list.limit, 2);
    assert_eq!(list.total, 4);
    assert_eq!(list.items.len(), 2);
    assert_eq!(list.items[0].name, "A.txt");
    assert_eq!(list.items[1].resource_type, ResourceType::Dir);
}

#[tokio::test]
async fn create_folder_uses_put() {
    let server = MockServer::start().await;

    Mock::given(method("PUT"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs/NewFolder"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "href": "https://cloud-api.yandex.net/v1/disk/resources?path=disk%3A%2FDocs%2FNewFolder",
            "method": "GET",
            "templated": false
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let link = client.create_folder("/Docs/NewFolder").await.unwrap();

    assert_eq!(link.method, "GET");
}

#[tokio::test]
async fn move_resource_returns_operation_link() {
    let server = MockServer::start().await;

    Mock::given(method("PUT"))
        .and(path("/v1/disk/resources/move"))
        .and(query_param("from", "/Docs/A.txt"))
        .and(query_param("path", "/Docs/B.txt"))
        .and(query_param("overwrite", "true"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(202).set_body_json(json!({
            "href": "https://cloud-api.yandex.net/v1/disk/operations/1",
            "method": "GET",
            "templated": false
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let link = client
        .move_resource("/Docs/A.txt", "/Docs/B.txt", true)
        .await
        .unwrap()
        .expect("expected operation link for 202");

    assert_eq!(
        link.href.as_str(),
        "https://cloud-api.yandex.net/v1/disk/operations/1"
    );
}

#[tokio::test]
async fn copy_resource_returns_operation_link() {
    let server = MockServer::start().await;

    Mock::given(method("PUT"))
        .and(path("/v1/disk/resources/copy"))
        .and(query_param("from", "/Docs/A.txt"))
        .and(query_param("path", "/Docs/C.txt"))
        .and(query_param("overwrite", "false"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(202).set_body_json(json!({
            "href": "https://cloud-api.yandex.net/v1/disk/operations/2",
            "method": "GET",
            "templated": false
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let link = client
        .copy_resource("/Docs/A.txt", "/Docs/C.txt", false)
        .await
        .unwrap()
        .expect("expected operation link for 202");

    assert_eq!(
        link.href.as_str(),
        "https://cloud-api.yandex.net/v1/disk/operations/2"
    );
}

#[tokio::test]
async fn delete_resource_returns_none_on_no_content() {
    let server = MockServer::start().await;

    Mock::given(method("DELETE"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs/Delete.txt"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let response = client
        .delete_resource("/Docs/Delete.txt", false)
        .await
        .unwrap();

    assert!(response.is_none());
}

#[tokio::test]
async fn delete_resource_returns_operation_link() {
    let server = MockServer::start().await;

    Mock::given(method("DELETE"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs/Delete.txt"))
        .and(query_param("permanently", "true"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(202).set_body_json(json!({
            "href": "https://cloud-api.yandex.net/v1/disk/operations/3",
            "method": "GET",
            "templated": false
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let response = client
        .delete_resource("/Docs/Delete.txt", true)
        .await
        .unwrap();

    let link = response.expect("expected operation link");
    assert_eq!(
        link.href.as_str(),
        "https://cloud-api.yandex.net/v1/disk/operations/3"
    );
}

#[tokio::test]
async fn get_operation_status_parses_response() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/operations/123"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "success"
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let status = client
        .get_operation_status(&format!("{}/v1/disk/operations/123", server.uri()))
        .await
        .unwrap();

    assert_eq!(status, OperationStatus::Success);
}

#[tokio::test]
async fn get_resource_supports_fields_param() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs/A.txt"))
        .and(query_param("fields", "name,path,type,md5"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "path": "/Docs/A.txt",
            "name": "A.txt",
            "type": "file",
            "md5": "deadbeef"
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let resource = client
        .get_resource_with_fields("/Docs/A.txt", Some(&["name", "path", "type", "md5"]))
        .await
        .unwrap();

    assert_eq!(resource.name, "A.txt");
    assert_eq!(resource.md5.as_deref(), Some("deadbeef"));
}

#[tokio::test]
async fn list_directory_all_pages_to_total() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs"))
        .and(query_param("limit", "2"))
        .and(query_param("offset", "0"))
        .and(query_param("fields", "name,path,type"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_embedded": {
                "limit": 2,
                "offset": 0,
                "total": 3,
                "items": [
                    {"path": "/Docs/A.txt", "name": "A.txt", "type": "file"},
                    {"path": "/Docs/B.txt", "name": "B.txt", "type": "file"}
                ]
            }
        })))
        .mount(&server)
        .await;

    Mock::given(method("GET"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Docs"))
        .and(query_param("limit", "2"))
        .and(query_param("offset", "1"))
        .and(query_param("fields", "name,path,type"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_embedded": {
                "limit": 2,
                "offset": 1,
                "total": 3,
                "items": [
                    {"path": "/Docs/B.txt", "name": "B.txt", "type": "file"},
                    {"path": "/Docs/C.txt", "name": "C.txt", "type": "file"}
                ]
            }
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let items = client
        .list_directory_all("/Docs", 2, Some(&["name", "path", "type"]))
        .await
        .unwrap();

    assert_eq!(items.len(), 3);
    assert_eq!(items[2].name, "C.txt");
}

#[tokio::test]
async fn api_error_classification_marks_rate_limit_retryable() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/v1/disk"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "3")
                .set_body_string("rate limit"),
        )
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let err = client
        .get_disk_info()
        .await
        .expect_err("expected API error");
    assert_eq!(err.classification(), Some(ApiErrorClass::RateLimit));
    assert!(err.is_retryable());
    assert_eq!(err.retry_after_secs(), Some(3));
}

#[tokio::test]
async fn api_error_classification_treats_insufficient_storage_as_permanent() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/disk"))
        .respond_with(ResponseTemplate::new(507).set_body_string("insufficient storage"))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let err = client
        .get_disk_info()
        .await
        .expect_err("expected API error");
    assert_eq!(err.classification(), Some(ApiErrorClass::Permanent));
    assert!(!err.is_retryable());
}

#[tokio::test]
async fn get_operation_status_rejects_mismatched_host() {
    let server = MockServer::start().await;
    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let err = client
        .get_operation_status("https://evil.example.com/v1/disk/operations/1")
        .await
        .expect_err("expected host mismatch error");
    match err {
        yadisk_core::YadiskError::Api { body, .. } => {
            assert!(
                body.contains("host mismatch"),
                "error should mention host mismatch: {body}"
            );
        }
        other => panic!("expected Api error, got: {other}"),
    }
}

#[tokio::test]
async fn get_operation_status_allows_same_host() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/disk/operations/42"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "in-progress"
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let status = client
        .get_operation_status(&format!("{}/v1/disk/operations/42", server.uri()))
        .await
        .unwrap();
    assert_eq!(status, OperationStatus::InProgress);
}

#[tokio::test]
async fn list_directory_all_breaks_on_empty_page() {
    let server = MockServer::start().await;

    // Server returns total=5 but an empty items list — must not loop forever
    Mock::given(method("GET"))
        .and(path("/v1/disk/resources"))
        .and(query_param("path", "/Empty"))
        .and(query_param("limit", "10"))
        .and(query_param("offset", "0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "_embedded": {
                "limit": 10,
                "offset": 0,
                "total": 5,
                "items": []
            }
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let items = client.list_directory_all("/Empty", 10, None).await.unwrap();
    assert!(
        items.is_empty(),
        "should return empty vec when server returns no items"
    );
}

#[tokio::test]
async fn move_resource_returns_none_on_201() {
    let server = MockServer::start().await;

    Mock::given(method("PUT"))
        .and(path("/v1/disk/resources/move"))
        .and(query_param("from", "/Docs/A.txt"))
        .and(query_param("path", "/Docs/B.txt"))
        .and(query_param("overwrite", "true"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "path": "/Docs/B.txt",
            "name": "B.txt",
            "type": "file",
            "size": 10
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let link = client
        .move_resource("/Docs/A.txt", "/Docs/B.txt", true)
        .await
        .unwrap();
    assert!(
        link.is_none(),
        "201 response should return None (immediate completion)"
    );
}

#[tokio::test]
async fn copy_resource_returns_none_on_201() {
    let server = MockServer::start().await;

    Mock::given(method("PUT"))
        .and(path("/v1/disk/resources/copy"))
        .and(query_param("from", "/Docs/A.txt"))
        .and(query_param("path", "/Docs/C.txt"))
        .and(query_param("overwrite", "false"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "path": "/Docs/C.txt",
            "name": "C.txt",
            "type": "file",
            "size": 10
        })))
        .mount(&server)
        .await;

    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let link = client
        .copy_resource("/Docs/A.txt", "/Docs/C.txt", false)
        .await
        .unwrap();
    assert!(
        link.is_none(),
        "201 response should return None (immediate completion)"
    );
}

#[tokio::test]
async fn base_url_with_path_prefix_is_preserved() {
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/proxy/yandex/v1/disk"))
        .and(header("authorization", "OAuth test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "total_space": 500,
            "used_space": 100,
            "trash_size": 0,
            "is_paid": false
        })))
        .mount(&server)
        .await;

    let base = format!("{}/proxy/yandex/", server.uri());
    let client = YadiskClient::with_base_url(&base, "test-token").unwrap();
    let info = client.get_disk_info().await.unwrap();
    assert_eq!(info.total_space, 500);
}

#[tokio::test]
async fn listing_is_repeated_if_the_folder_changes_between_pages() {
    let server = MockServer::start().await;
    let page = |offset: &str, items: &[&str], times: u64| {
        let items: Vec<_> = items
            .iter()
            .map(|name| json!({"path": format!("/{name}"), "name": name, "type": "file"}))
            .collect();
        Mock::given(method("GET"))
            .and(query_param("offset", offset))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "_embedded": {"limit": 2, "offset": 0, "total": 3, "items": items}
            })))
            .up_to_n_times(times)
            .mount(&server)
    };
    page("0", &["a", "b"], 1).await;
    // "a" is deleted here, so "c" moves to the first page.
    page("1", &["c", "d"], 1).await;
    page("0", &["b", "c"], 1).await;
    page("1", &["c", "d"], 1).await;
    let client = YadiskClient::with_base_url(&server.uri(), "test-token").unwrap();
    let items = client.list_directory_all("/", 2, None).await.unwrap();
    let names: Vec<_> = items.iter().map(|item| item.name.as_str()).collect();
    assert_eq!(names, ["b", "c", "d"]);
}
