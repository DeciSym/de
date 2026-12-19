// Copyright (c) 2025, Decisym, LLC
// Licensed under the BSD 3-Clause License (see LICENSE file in the project root).

#![allow(
    clippy::uninlined_format_args,
    clippy::unnecessary_wraps,
    clippy::needless_raw_string_hashes,
    clippy::single_char_pattern
)]

#[cfg(feature = "server")]
mod server_tests {
    use de::serve::{
        GraphStoreWrite, HdtDirectory, HttpError, RequestBody, ResponseBody, ServiceOptions,
        SparqlService, StoreGraph, Triples, UpdateExecutor, Written, Yasgui,
    };
    use de::sparql::AggregateHdt;
    use http::{Method, Request, StatusCode};
    use sparesults::{QueryResultsFormat, QueryResultsParser, ReaderQueryResultsParserOutput};
    use std::io::Read as _;
    use std::io::Write;
    use std::path::Path;
    use std::time::{Duration, Instant};
    use tempfile::tempdir;

    // W3C SPARQL 1.1 Query examples:
    // https://www.w3.org/TR/sparql11-query/#basicpatterns
    // https://www.w3.org/TR/sparql11-query/#triplePatterns
    const DC_TITLE: &str = "<http://purl.org/dc/elements/1.1/title>";
    const BOOK1_IRI: &str = "<http://example.org/book/book1>";
    const BOOK2_IRI: &str = "<http://example.org/book/book2>";

    fn parse_boolean_json_result(body: &str) -> anyhow::Result<bool> {
        let parsed = QueryResultsParser::from_format(QueryResultsFormat::Json)
            .for_reader(std::io::Cursor::new(body.as_bytes()))?;
        match parsed {
            ReaderQueryResultsParserOutput::Boolean(value) => Ok(value),
            ReaderQueryResultsParserOutput::Solutions(_) => Err(anyhow::anyhow!(
                "expected boolean result, got solution bindings"
            )),
        }
    }

    fn parse_solution_rows_json(body: &str) -> anyhow::Result<(Vec<String>, Vec<Vec<String>>)> {
        let parsed = QueryResultsParser::from_format(QueryResultsFormat::Json)
            .for_reader(std::io::Cursor::new(body.as_bytes()))?;
        match parsed {
            ReaderQueryResultsParserOutput::Boolean(_) => Err(anyhow::anyhow!(
                "expected solution bindings, got boolean result"
            )),
            ReaderQueryResultsParserOutput::Solutions(solutions) => {
                let variables = solutions
                    .variables()
                    .iter()
                    .map(|var| var.as_str().to_string())
                    .collect::<Vec<_>>();
                let mut rows = Vec::new();
                for solution in solutions {
                    let solution = solution?;
                    let row = variables
                        .iter()
                        .map(|name| {
                            solution
                                .get(name.as_str())
                                .map_or_else(|| String::from("<UNBOUND>"), ToString::to_string)
                        })
                        .collect::<Vec<_>>();
                    rows.push(row);
                }
                rows.sort_unstable();
                Ok((variables, rows))
            }
        }
    }

    // Helper to create test HDT files
    async fn setup_test_store() -> anyhow::Result<(tempfile::TempDir, AggregateHdt)> {
        let tmp_dir = tempdir()?;

        let book1_nt = tmp_dir.path().join("book1.nt");
        let book2_nt = tmp_dir.path().join("book2.nt");
        std::fs::write(
            &book1_nt,
            format!("{BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" .\n"),
        )?;
        std::fs::write(
            &book2_nt,
            format!("{BOOK2_IRI} {DC_TITLE} \"The Semantic Web\" .\n"),
        )?;

        // Create test HDTs from W3C-style SPARQL example data.
        let book1_hdt = tmp_dir.path().join("book1.hdt");
        de::create::do_create(
            &book1_hdt.to_string_lossy(),
            &[book1_nt.to_string_lossy().to_string()],
        )
        .await?;

        let book2_hdt = tmp_dir.path().join("book2.hdt");
        de::create::do_create(
            &book2_hdt.to_string_lossy(),
            &[book2_nt.to_string_lossy().to_string()],
        )
        .await?;

        // Create AggregateHdt store
        let store = AggregateHdt::new(&[
            book1_hdt.to_string_lossy().to_string(),
            book2_hdt.to_string_lossy().to_string(),
        ])?;

        Ok((tmp_dir, store))
    }

    /// The IRI of the graph in a file, which comes from the file's canonical
    /// path: on Windows the temporary directory can be a short name, such as
    /// `C:\Users\LONGNA~1`.
    fn file_graph_uri(work_dir: &Path, name: &str) -> String {
        let work_dir = work_dir.canonicalize().expect("the directory exists");
        de::file_graph_uri_for_path(&work_dir.join(name)).expect("the path has an IRI")
    }

    // Helper to read body from response
    fn read_body(response: http::Response<ResponseBody>) -> anyhow::Result<String> {
        let mut body = response.into_body().into_reader();
        let mut content = Vec::new();
        body.read_to_end(&mut content)?;
        String::from_utf8(content).map_err(anyhow::Error::from)
    }

    fn create_large_nt_dataset(path: &Path, triples: usize) -> anyhow::Result<()> {
        let mut output = std::io::BufWriter::new(std::fs::File::create(path)?);
        for i in 0..triples {
            writeln!(
                output,
                "<http://example.org/book/book{i}> {DC_TITLE} \"SPARQL Tutorial {i}\" ."
            )?;
        }
        Ok(())
    }

    // Helper to convert HttpError to anyhow::Error
    fn handle_response(
        result: Result<http::Response<ResponseBody>, HttpError>,
    ) -> anyhow::Result<http::Response<ResponseBody>> {
        result.map_err(|e| anyhow::anyhow!("HTTP Error {}: {}", e.status(), e.message()))
    }

    /// Answers `request` with a service over `store`, whose files are in `location`.
    fn handle(
        request: &mut Request<RequestBody>,
        store: &AggregateHdt,
        location: &Path,
    ) -> Result<http::Response<ResponseBody>, HttpError> {
        SparqlService::new(HdtDirectory::with_store(store.clone(), location)).try_handle(request)
    }

    #[tokio::test]
    async fn test_sparql_query_post() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        let query = format!("SELECT ?title WHERE {{ {BOOK1_IRI} {DC_TITLE} ?title . }}");

        let mut request = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/query")
            .header("Content-Type", "application/sparql-query")
            .header("Accept", "application/sparql-results+json")
            .body(RequestBody::from(query))
            .unwrap();

        let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;

        assert_eq!(response.status(), StatusCode::OK);
        let body_text = read_body(response)?;
        let (variables, rows) = parse_solution_rows_json(&body_text)?;
        assert_eq!(variables, vec!["title"]);
        assert_eq!(rows, vec![vec![String::from("\"SPARQL Tutorial\"")]]);

        Ok(())
    }

    #[tokio::test]
    async fn test_sparql_query_respects_default_graph_uri() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        let book2_graph = file_graph_uri(tmp_dir.path(), "book2.hdt");
        let encode = |value: &str| {
            url::form_urlencoded::byte_serialize(value.as_bytes()).collect::<String>()
        };
        let query = format!("ASK {{ {BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" . }}");
        let encoded_query = encode(&query);

        // Without graph scoping, the default dataset includes both HDT graphs.
        let mut request = Request::builder()
            .method(Method::GET)
            .uri(format!("http://localhost/query?query={encoded_query}"))
            .header("Accept", "application/sparql-results+json")
            .body(RequestBody::empty())
            .unwrap();

        let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;
        let body_text = read_body(response)?;
        assert!(parse_boolean_json_result(&body_text)?);

        // Scoping default graph to book2 excludes book1 triples.
        let mut request = Request::builder()
            .method(Method::GET)
            .uri(format!(
                "http://localhost/query?query={encoded_query}&default-graph-uri={}",
                encode(&book2_graph)
            ))
            .header("Accept", "application/sparql-results+json")
            .body(RequestBody::empty())
            .unwrap();

        let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;
        let body_text = read_body(response)?;
        assert!(!parse_boolean_json_result(&body_text)?);
        Ok(())
    }

    /// The default graph is the merge of the store's files, so a triple two
    /// files share is in it once, whether `default-graph-uri` names the files
    /// or not. `GRAPH ?g` still finds it in each file.
    #[tokio::test]
    async fn test_sparql_query_default_graph_holds_shared_triple_once() -> anyhow::Result<()> {
        let tmp_dir = tempdir()?;
        let book1 = format!("{BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" .\n");
        let book2 = format!("{BOOK2_IRI} {DC_TITLE} \"The Semantic Web\" .\n");
        let mut hdts = Vec::new();
        for (name, ntriples) in [("book1", book1.clone()), ("books", book1 + &book2)] {
            let nt = tmp_dir.path().join(format!("{name}.nt"));
            let hdt = tmp_dir.path().join(format!("{name}.hdt"));
            std::fs::write(&nt, ntriples)?;
            de::create::do_create(&hdt.to_string_lossy(), &[nt.to_string_lossy().to_string()])
                .await?;
            hdts.push(hdt.to_string_lossy().to_string());
        }
        let store = AggregateHdt::new(&hdts)?;

        let encode = |value: &str| {
            url::form_urlencoded::byte_serialize(value.as_bytes()).collect::<String>()
        };
        let select = |query: &str, dataset: &str| -> anyhow::Result<Vec<Vec<String>>> {
            let mut request = Request::builder()
                .method(Method::GET)
                .uri(format!(
                    "http://localhost/query?query={}{dataset}",
                    encode(query)
                ))
                .header("Accept", "application/sparql-results+json")
                .body(RequestBody::empty())?;
            let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;
            Ok(parse_solution_rows_json(&read_body(response)?)?.1)
        };

        let both_files = ["book1.hdt", "books.hdt"]
            .map(|name| {
                format!(
                    "&default-graph-uri={}",
                    encode(&file_graph_uri(tmp_dir.path(), name))
                )
            })
            .concat();
        let titles = format!("SELECT ?title WHERE {{ ?book {DC_TITLE} ?title }}");
        for dataset in ["", both_files.as_str()] {
            assert_eq!(
                select(&titles, dataset)?,
                [["\"SPARQL Tutorial\""], ["\"The Semantic Web\""]],
                "dataset {dataset:?}"
            );
        }

        let graphs = format!("SELECT ?g WHERE {{ GRAPH ?g {{ {BOOK1_IRI} {DC_TITLE} ?title }} }}");
        assert_eq!(select(&graphs, "")?.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_sparql_query_ask() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        let query = format!("ASK {{ {BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" . }}");

        let mut request = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/query")
            .header("Content-Type", "application/sparql-query")
            .header("Accept", "application/sparql-results+json")
            .body(RequestBody::from(query))
            .unwrap();

        let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;

        assert_eq!(response.status(), StatusCode::OK);
        let body_text = read_body(response)?;
        assert!(parse_boolean_json_result(&body_text)?);

        Ok(())
    }

    #[tokio::test]
    async fn test_sparql_query_streams_large_solution_set() -> anyhow::Result<()> {
        let tmp_dir = tempdir()?;

        let large_nt = tmp_dir.path().join("large.nt");
        create_large_nt_dataset(&large_nt, 50_000)?;

        let large_hdt = tmp_dir.path().join("large.hdt");
        de::create::do_create(
            &large_hdt.to_string_lossy(),
            &[large_nt.to_string_lossy().to_string()],
        )
        .await?;

        let store = AggregateHdt::new(&[large_hdt.to_string_lossy().to_string()])?;

        let encode = |value: &str| {
            url::form_urlencoded::byte_serialize(value.as_bytes()).collect::<String>()
        };
        let query = format!("SELECT ?book WHERE {{ ?book {DC_TITLE} ?title . }}");
        let encoded_query = encode(&query);

        let mut request = Request::builder()
            .method(Method::GET)
            .uri(format!("http://localhost/query?query={encoded_query}"))
            .header("Accept", "application/sparql-results+json")
            .body(RequestBody::empty())
            .unwrap();

        let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;

        assert_eq!(response.status(), StatusCode::OK);
        let body_text = read_body(response)?;
        let result_count = body_text.matches("http://example.org/book/book").count();
        assert_eq!(result_count, 50_000);
        Ok(())
    }

    #[tokio::test]
    async fn test_sparql_query_service_description() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        // Test GET to /query without query parameter (should return service description)
        let mut request = Request::builder()
            .method(Method::GET)
            .uri("http://localhost/query")
            .header("Accept", "text/turtle")
            .body(RequestBody::empty())
            .unwrap();

        let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;

        assert_eq!(response.status(), StatusCode::OK);
        let content_type = response
            .headers()
            .get("Content-Type")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(content_type.contains("text/turtle") || content_type.contains("turtle"));

        Ok(())
    }

    #[tokio::test]
    async fn test_update_create_graph_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        // Test CREATE GRAPH
        let update = "CREATE GRAPH <http://example.org/newgraph>";

        let mut request = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/update")
            .header("Content-Type", "application/sparql-update")
            .body(RequestBody::from(update))
            .unwrap();

        let result = handle(&mut request, &store, tmp_dir.path());
        assert!(result.is_err());
        let error = result.unwrap_err();
        let (status, msg) = (error.status(), error.message());
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert!(msg.contains("SPARQL Update is not supported"));

        Ok(())
    }

    #[tokio::test]
    async fn test_update_insert_data_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        // Test INSERT DATA to a new graph
        let update = r#"
            PREFIX dc: <http://purl.org/dc/elements/1.1/>
            INSERT DATA {
                GRAPH <http://example.org/newgraph> {
                    <http://example.org/book/book3> dc:title "The Semantic Web" .
                }
            }
        "#;

        let mut request = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/update")
            .header("Content-Type", "application/sparql-update")
            .body(RequestBody::from(update))
            .unwrap();

        let result = handle(&mut request, &store, tmp_dir.path());
        assert!(result.is_err());
        let error = result.unwrap_err();
        let (status, msg) = (error.status(), error.message());
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert!(msg.contains("SPARQL Update is not supported"));

        Ok(())
    }

    #[tokio::test]
    async fn test_update_delete_data_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        // Test that DELETE DATA is forbidden (read-only for existing graphs)
        let book1_graph = file_graph_uri(tmp_dir.path(), "book1.hdt");
        let update = format!(
            r#"
            PREFIX dc: <http://purl.org/dc/elements/1.1/>
            DELETE DATA {{
                GRAPH <{}> {{
                    <http://example.org/book/book1> dc:title "SPARQL Tutorial" .
                }}
            }}
        "#,
            book1_graph
        );

        let mut request = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/update")
            .header("Content-Type", "application/sparql-update")
            .body(RequestBody::from(update))
            .unwrap();

        // DELETE DATA should return NOT_IMPLEMENTED status.
        let result: Result<http::Response<ResponseBody>, HttpError> =
            handle(&mut request, &store, tmp_dir.path());
        assert!(result.is_err());
        let error = result.unwrap_err();
        let (status, msg) = (error.status(), error.message());
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert!(msg.contains("SPARQL Update is not supported"));

        Ok(())
    }

    fn assert_store_not_implemented(
        store: &AggregateHdt,
        tmp_dir: &tempfile::TempDir,
        method: Method,
        uri: &str,
        body: RequestBody,
        content_type: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut request_builder = Request::builder().method(method).uri(uri);
        if let Some(content_type) = content_type {
            request_builder = request_builder.header("Content-Type", content_type);
        }
        let mut request = request_builder.body(body).unwrap();

        let result = handle(&mut request, store, tmp_dir.path());
        assert!(result.is_err());
        let error = result.unwrap_err();
        let (status, message) = (error.status(), error.message());
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
        assert!(message.contains("Graph Store Protocol is not supported"));
        Ok(())
    }

    #[tokio::test]
    async fn test_store_get_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        assert_store_not_implemented(
            &store,
            &tmp_dir,
            Method::GET,
            "http://localhost/store?graph=http://example.org/book/book1",
            RequestBody::empty(),
            None,
        )
    }

    #[tokio::test]
    async fn test_store_put_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        assert_store_not_implemented(
            &store,
            &tmp_dir,
            Method::PUT,
            "http://localhost/store?graph=http://example.org/newgraph",
            RequestBody::from("@prefix ex: <http://example.org/> . ex:s ex:p ex:o ."),
            Some("text/turtle"),
        )
    }

    #[tokio::test]
    async fn test_store_post_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        assert_store_not_implemented(
            &store,
            &tmp_dir,
            Method::POST,
            "http://localhost/store",
            RequestBody::from(
                "<http://example.org/s> <http://example.org/p> <http://example.org/o> .",
            ),
            Some("application/n-triples"),
        )
    }

    #[tokio::test]
    async fn test_store_delete_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        assert_store_not_implemented(
            &store,
            &tmp_dir,
            Method::DELETE,
            "http://localhost/store?default",
            RequestBody::empty(),
            None,
        )
    }

    #[tokio::test]
    async fn test_store_head_not_implemented() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        assert_store_not_implemented(
            &store,
            &tmp_dir,
            Method::HEAD,
            "http://localhost/store?graph=http://example.org/any",
            RequestBody::empty(),
            None,
        )
    }

    /// Graph results default to N-Triples, or Turtle for `text/*`, and a
    /// specific type is still honored.
    #[tokio::test]
    async fn test_graph_result_formats() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        let construct: String =
            url::form_urlencoded::byte_serialize(b"CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }")
                .collect();

        for (accept, expected) in [
            (None, "application/n-triples"),
            (Some("*/*"), "application/n-triples"),
            (Some("application/*"), "application/n-triples"),
            (Some("text/*"), "text/turtle"),
            (Some("application/n-quads"), "application/n-quads"),
            (
                Some("text/turtle;q=0.5, application/rdf+xml"),
                "application/rdf+xml",
            ),
        ] {
            for uri in [
                format!("http://localhost/query?query={construct}"),
                // The service description is a graph too.
                "http://localhost/query".to_string(),
            ] {
                let mut request = Request::get(&uri);
                if let Some(accept) = accept {
                    request = request.header("Accept", accept);
                }
                let mut request = request.body(RequestBody::empty())?;
                let response = handle_response(handle(&mut request, &store, tmp_dir.path()))?;
                assert_eq!(
                    response.headers().get("Content-Type"),
                    Some(&http::HeaderValue::from_static(expected)),
                    "{uri} with Accept {accept:?}"
                );
            }
        }

        // N-Triples for the default: the same lines N-Quads would have had.
        let mut request = Request::get(format!("http://localhost/query?query={construct}"))
            .body(RequestBody::empty())?;
        let body = read_body(handle_response(handle(
            &mut request,
            &store,
            tmp_dir.path(),
        ))?)?;
        assert!(body.contains(&format!("{BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" .")));

        Ok(())
    }

    /// A server's own routes can share the service's `HdtDirectory`: after
    /// they write a file into the directory, a refresh shows it to both.
    #[tokio::test]
    async fn test_shared_hdt_directory() -> anyhow::Result<()> {
        use std::sync::Arc;

        let (tmp_dir, _store) = setup_test_store().await?;
        let book2 = tmp_dir.path().join("book2.hdt");
        let aside = tmp_dir.path().join("book2.hdt.aside");
        std::fs::rename(&book2, &aside)?;

        let dir = Arc::new(HdtDirectory::new(tmp_dir.path())?);
        let service = SparqlService::new(Arc::clone(&dir));
        let query: String =
            url::form_urlencoded::byte_serialize(format!("ASK {{ {BOOK2_IRI} ?p ?o }}").as_bytes())
                .collect();
        let ask = |service: &SparqlService| -> anyhow::Result<bool> {
            let mut request = Request::get(format!("http://localhost/query?query={query}"))
                .header("Accept", "application/sparql-results+json")
                .body(RequestBody::empty())?;
            parse_boolean_json_result(&read_body(handle_response(
                service.try_handle(&mut request),
            )?)?)
        };
        assert!(!ask(&service)?);

        // What a route that writes a graph does: the file, then a refresh.
        std::fs::rename(&aside, &book2)?;
        de::serve::DatasetSource::refresh(dir.as_ref())?;
        let graphs = dir.store().graph_names()?;
        assert!(
            graphs.iter().any(|graph| graph.ends_with("book2.hdt")),
            "{graphs:?}"
        );
        assert!(ask(&service)?);

        Ok(())
    }

    /// The HDT files in a directory's subdirectories are served with
    /// `with_subdirectories`, and only then.
    #[tokio::test]
    async fn test_hdt_directory_subdirectories() -> anyhow::Result<()> {
        let (tmp_dir, _store) = setup_test_store().await?;
        let nested = tmp_dir.path().join("nested").join("deeper");
        std::fs::create_dir_all(&nested)?;
        std::fs::rename(tmp_dir.path().join("book2.hdt"), nested.join("book2.hdt"))?;
        // A link back up the tree is followed once, not forever.
        #[cfg(unix)]
        std::os::unix::fs::symlink(tmp_dir.path(), nested.join("loop"))?;

        let query: String =
            url::form_urlencoded::byte_serialize(format!("ASK {{ {BOOK2_IRI} ?p ?o }}").as_bytes())
                .collect();
        for (source, served) in [
            (HdtDirectory::new(tmp_dir.path())?, false),
            (
                HdtDirectory::new(tmp_dir.path())?.with_subdirectories(),
                true,
            ),
        ] {
            let service = SparqlService::new(source);
            let mut request = Request::get(format!("http://localhost/query?query={query}"))
                .header("Accept", "application/sparql-results+json")
                .body(RequestBody::empty())?;
            let body = read_body(handle_response(service.try_handle(&mut request))?)?;
            assert_eq!(parse_boolean_json_result(&body)?, served);
        }

        Ok(())
    }

    /// A method `/query` doesn't accept is 405, with `Allow` naming those it
    /// does, while `/update` is 501 whatever the method.
    #[tokio::test]
    async fn test_wrong_method_on_query_is_405() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        for method in [Method::PUT, Method::DELETE, Method::PATCH, Method::HEAD] {
            let mut request = Request::builder()
                .method(method.clone())
                .uri("http://localhost/query?query=ASK%20%7B%7D")
                .body(RequestBody::empty())
                .unwrap();
            let error = handle(&mut request, &store, tmp_dir.path())
                .err()
                .ok_or_else(|| anyhow::anyhow!("{method} /query was answered"))?;
            assert_eq!(error.status(), StatusCode::METHOD_NOT_ALLOWED, "{method}");
            assert_eq!(
                error.headers().get(http::header::ALLOW),
                Some(&http::HeaderValue::from_static("GET, POST")),
                "{method}"
            );
        }
        for method in [Method::PUT, Method::DELETE] {
            let mut request = Request::builder()
                .method(method.clone())
                .uri("http://localhost/update")
                .body(RequestBody::empty())
                .unwrap();
            let error = handle(&mut request, &store, tmp_dir.path())
                .err()
                .ok_or_else(|| anyhow::anyhow!("{method} /update was answered"))?;
            assert_eq!(error.status(), StatusCode::NOT_IMPLEMENTED, "{method}");
        }

        Ok(())
    }

    /// The query page's paths answer GET and HEAD, and a 405 with `Allow` to
    /// any other method.
    #[tokio::test]
    async fn test_wrong_method_on_query_page_is_405() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        let service =
            SparqlService::new(HdtDirectory::with_store(store, tmp_dir.path())).with_routes(Yasgui);

        let mut request = Request::post("http://localhost/").body(RequestBody::empty())?;
        let response = service.handle(&mut request);
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            response.headers().get(http::header::ALLOW),
            Some(&http::HeaderValue::from_static("GET, HEAD"))
        );

        let mut request = Request::head("http://localhost/").body(RequestBody::empty())?;
        assert_eq!(service.handle(&mut request).status(), StatusCode::OK);

        Ok(())
    }

    #[tokio::test]
    async fn test_store_prefix_path_is_not_treated_as_store() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        let mut request = Request::builder()
            .method(Method::GET)
            .uri("http://localhost/storehouse")
            .body(RequestBody::empty())
            .unwrap();

        let result = handle(&mut request, &store, tmp_dir.path());
        assert!(result.is_err());
        let error = result.unwrap_err();
        let (status, _message) = (error.status(), error.message());
        assert_eq!(status, StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn test_invalid_sparql_query() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        // Test invalid SPARQL query
        let query = "INVALID SPARQL QUERY";

        let mut request = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/query")
            .header("Content-Type", "application/sparql-query")
            .header("Accept", "application/sparql-results+json")
            .body(RequestBody::from(query))
            .unwrap();

        // Invalid query should return an error
        let result = handle(&mut request, &store, tmp_dir.path());
        assert!(result.is_err());
        let error = result.unwrap_err();
        let (status, msg) = (error.status(), error.message());
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // Check that the error message contains some indication of parsing error
        assert!(msg.contains("expected") || msg.contains("error"));

        Ok(())
    }

    /// A query that fails before its first result gets the error's status,
    /// not a 200 whose body is cut off. A SERVICE call is 501 whether it
    /// fails during evaluation (ASK) or as the results are read (SELECT and
    /// CONSTRUCT).
    #[tokio::test]
    async fn test_unsupported_service_is_501() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;

        for query in [
            "SELECT * WHERE { SERVICE <http://127.0.0.1:9/sparql> { ?s ?p ?o } }",
            "CONSTRUCT { ?s ?p ?o } WHERE { SERVICE <http://127.0.0.1:9/sparql> { ?s ?p ?o } }",
            "ASK { SERVICE <http://127.0.0.1:9/sparql> { ?s ?p ?o } }",
        ] {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri("http://localhost/query")
                .header("Content-Type", "application/sparql-query")
                .body(RequestBody::from(query))
                .unwrap();
            let error = handle(&mut request, &store, tmp_dir.path())
                .err()
                .ok_or_else(|| anyhow::anyhow!("answered with a success: {query}"))?;
            assert_eq!(error.status(), StatusCode::NOT_IMPLEMENTED, "{query}");
            assert!(
                error.message().contains("http://127.0.0.1:9/sparql"),
                "{query}: {}",
                error.message()
            );
        }

        Ok(())
    }

    /// A query that runs past the service's timeout before its first results
    /// gets a 503, instead of running on.
    #[tokio::test]
    async fn test_query_timeout_is_503() -> anyhow::Result<()> {
        let tmp_dir = tempdir()?;
        let nt = tmp_dir.path().join("titles.nt");
        create_large_nt_dataset(&nt, 2_000)?;
        let hdt = tmp_dir.path().join("titles.hdt");
        de::create::do_create(&hdt.to_string_lossy(), &[nt.to_string_lossy().to_string()]).await?;
        let store = AggregateHdt::new(&[hdt.to_string_lossy().to_string()])?;

        let mut options = ServiceOptions::default();
        options.query_timeout = Some(Duration::from_millis(200));
        let service = SparqlService::new(HdtDirectory::with_store(store, tmp_dir.path()))
            .with_options(options);

        // 2,000² pairs, which take a debug build minutes to count.
        let query = format!(
            "SELECT (COUNT(*) AS ?n) WHERE {{ ?a {DC_TITLE} ?x . ?b {DC_TITLE} ?y . FILTER(?x != ?y) }}"
        );
        let mut request = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/query")
            .header("Content-Type", "application/sparql-query")
            .body(RequestBody::from(query))
            .unwrap();
        let started = Instant::now();
        let error = service
            .try_handle(&mut request)
            .err()
            .ok_or_else(|| anyhow::anyhow!("answered within the timeout"))?;
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(error.message().contains("timeout"), "{}", error.message());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "answered after {:?}",
            started.elapsed()
        );

        Ok(())
    }

    /// The API as a downstream server uses it: a data source and routes of
    /// its own around the same SPARQL endpoint.
    #[tokio::test]
    async fn test_custom_source_and_routes() -> anyhow::Result<()> {
        use de::serve::{DatasetSelection, DatasetSource, Routes, ServeDataset};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counting {
            inner: HdtDirectory,
            refreshes: Arc<AtomicUsize>,
            opens: Arc<AtomicUsize>,
        }
        impl DatasetSource for Counting {
            fn refresh(&self) -> Result<(), HttpError> {
                self.refreshes.fetch_add(1, Ordering::SeqCst);
                self.inner.refresh()
            }
            fn open(
                &self,
                selection: &DatasetSelection,
            ) -> Result<Box<dyn ServeDataset + '_>, HttpError> {
                self.opens.fetch_add(1, Ordering::SeqCst);
                self.inner.open(selection)
            }
        }
        struct Hello;
        impl Routes for Hello {
            fn route(
                &self,
                request: &mut Request<RequestBody>,
            ) -> Option<Result<http::Response<ResponseBody>, HttpError>> {
                (request.uri().path() == "/hello")
                    .then(|| Ok(http::Response::new(ResponseBody::from("hello"))))
            }
        }

        let (tmp_dir, store) = setup_test_store().await?;
        let refreshes = Arc::new(AtomicUsize::new(0));
        let opens = Arc::new(AtomicUsize::new(0));
        let service = SparqlService::new(Counting {
            inner: HdtDirectory::with_store(store, tmp_dir.path()),
            refreshes: Arc::clone(&refreshes),
            opens: Arc::clone(&opens),
        })
        .with_routes(Hello);

        // The route answers its own path...
        let mut request = Request::get("http://localhost/hello").body(RequestBody::empty())?;
        assert_eq!(
            read_body(handle_response(service.try_handle(&mut request))?)?,
            "hello"
        );

        // ...and leaves the rest to the endpoint, which reads from the source.
        let query: String = url::form_urlencoded::byte_serialize(b"ASK { ?s ?p ?o }").collect();
        let mut request = Request::get(format!("http://localhost/query?query={query}"))
            .header("Accept", "application/sparql-results+json")
            .body(RequestBody::empty())?;
        let body = read_body(handle_response(service.try_handle(&mut request))?)?;
        assert!(parse_boolean_json_result(&body)?);
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
        assert_eq!(opens.load(Ordering::SeqCst), 1);

        // Without the query page's routes, / isn't found.
        let mut request = Request::get("http://localhost/").body(RequestBody::empty())?;
        assert_eq!(
            service.try_handle(&mut request).unwrap_err().status(),
            StatusCode::NOT_FOUND
        );
        Ok(())
    }

    /// A service with the Graph Store Protocol's reads on.
    fn store_reader(source: impl de::serve::DatasetSource) -> SparqlService {
        let mut options = ServiceOptions::default();
        options.graph_store_read = true;
        SparqlService::new(source).with_options(options)
    }

    /// A source that doesn't say which graphs it has: the service finds out
    /// by opening the data and asking for the graph.
    #[tokio::test]
    async fn test_store_reads_through_a_custom_source() -> anyhow::Result<()> {
        use de::serve::{DatasetSelection, DatasetSource, ServeDataset};

        struct Plain(HdtDirectory);
        impl DatasetSource for Plain {
            fn refresh(&self) -> Result<(), HttpError> {
                self.0.refresh()
            }
            fn open(
                &self,
                selection: &DatasetSelection,
            ) -> Result<Box<dyn ServeDataset + '_>, HttpError> {
                self.0.open(selection)
            }
        }

        let (tmp_dir, store) = setup_test_store().await?;
        let book1 = file_graph_uri(tmp_dir.path(), "book1.hdt");
        let service = store_reader(Plain(HdtDirectory::with_store(store, tmp_dir.path())));
        let get = |graph: &str| -> Result<http::Response<ResponseBody>, HttpError> {
            let graph: String = url::form_urlencoded::byte_serialize(graph.as_bytes()).collect();
            let mut request = Request::get(format!("http://localhost/store?graph={graph}"))
                .body(RequestBody::empty())
                .unwrap();
            service.try_handle(&mut request)
        };
        let body = read_body(handle_response(get(&book1))?)?;
        assert_eq!(
            body,
            format!("{BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" .\n")
        );
        assert_eq!(
            get("http://example.org/missing").unwrap_err().status(),
            StatusCode::NOT_FOUND
        );
        Ok(())
    }

    /// A path under /store names the graph whose IRI is the request's URL.
    #[tokio::test]
    async fn test_store_direct_graph_identification() -> anyhow::Result<()> {
        let tmp_dir = tempdir()?;
        let nt = tmp_dir.path().join("book.nt");
        std::fs::write(
            &nt,
            format!("{BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" .\n"),
        )?;
        de::create::do_create_with_options(
            Some(&tmp_dir.path().join("book.hdt").to_string_lossy()),
            &[nt.to_string_lossy().into_owned()],
            false,
            Some("http://localhost/store/books/1"),
            &[],
            None,
            None,
        )
        .await?;
        let service = store_reader(HdtDirectory::new(tmp_dir.path())?);
        for uri in [
            "http://localhost/store/books/1",
            "http://localhost/store?graph=/store/books/1",
        ] {
            let mut request = Request::get(uri)
                .header("Accept", "application/n-triples")
                .body(RequestBody::empty())?;
            let body = read_body(handle_response(service.try_handle(&mut request))?)?;
            assert_eq!(
                body,
                format!("{BOOK1_IRI} {DC_TITLE} \"SPARQL Tutorial\" .\n"),
                "{uri}"
            );
        }
        let mut request =
            Request::get("http://localhost/store/books/2").body(RequestBody::empty())?;
        assert_eq!(
            service.try_handle(&mut request).unwrap_err().status(),
            StatusCode::NOT_FOUND
        );
        Ok(())
    }

    /// With only the reads on, writes still get 501, and other methods 405.
    #[tokio::test]
    async fn test_store_reads_alone_leave_writes_501() -> anyhow::Result<()> {
        let (tmp_dir, store) = setup_test_store().await?;
        let service = store_reader(HdtDirectory::with_store(store, tmp_dir.path()));
        let status = |method: Method| -> StatusCode {
            let mut request = Request::builder()
                .method(method)
                .uri("http://localhost/store?graph=http://example.org/g")
                .header("Content-Type", "application/n-triples")
                .body(RequestBody::from(
                    "<http://example.org/s> <http://example.org/p> <http://example.org/o> .",
                ))
                .unwrap();
            match service.try_handle(&mut request) {
                Ok(response) => response.status(),
                Err(error) => error.status(),
            }
        };
        for method in [Method::PUT, Method::POST, Method::DELETE] {
            assert_eq!(
                status(method.clone()),
                StatusCode::NOT_IMPLEMENTED,
                "{method}"
            );
        }
        let mut request = Request::builder()
            .method(Method::PATCH)
            .uri("http://localhost/store")
            .body(RequestBody::empty())?;
        let error = service.try_handle(&mut request).unwrap_err();
        assert_eq!(error.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(error.headers().get("allow").unwrap(), "GET, HEAD");
        Ok(())
    }

    /// A call to a writer: the method, the graph, and the triples, in
    /// N-Triples without the final ` .`.
    type Call = (&'static str, StoreGraph, Vec<String>);

    /// A writer that records what it's asked to do, and keeps only the
    /// names of the graphs it has.
    #[derive(Clone, Default)]
    struct Recorder {
        calls: std::sync::Arc<std::sync::Mutex<Vec<Call>>>,
        graphs: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<StoreGraph>>>,
    }

    impl Recorder {
        fn record(
            &self,
            call: &'static str,
            graph: &StoreGraph,
            triples: &mut Triples<'_>,
        ) -> Result<Written, HttpError> {
            let triples = triples
                .map(|triple| triple.map(|triple| triple.to_string()))
                .collect::<Result<Vec<_>, _>>()?;
            self.calls
                .lock()
                .unwrap()
                .push((call, graph.clone(), triples));
            Ok(if self.graphs.lock().unwrap().insert(graph.clone()) {
                Written::Created
            } else {
                Written::Existed
            })
        }

        fn calls(&self) -> Vec<Call> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl GraphStoreWrite for Recorder {
        fn replace(
            &self,
            graph: &StoreGraph,
            triples: &mut Triples<'_>,
        ) -> Result<Written, HttpError> {
            self.record("replace", graph, triples)
        }

        fn merge(
            &self,
            graph: &StoreGraph,
            triples: &mut Triples<'_>,
        ) -> Result<Written, HttpError> {
            self.record("merge", graph, triples)
        }

        fn delete(&self, graph: &StoreGraph) -> Result<bool, HttpError> {
            self.calls
                .lock()
                .unwrap()
                .push(("delete", graph.clone(), Vec::new()));
            Ok(self.graphs.lock().unwrap().remove(graph))
        }
    }

    /// The status and headers of `service`'s answer.
    fn answer(
        service: &SparqlService,
        method: Method,
        uri: &str,
        content_type: Option<&str>,
        body: &str,
    ) -> (StatusCode, http::HeaderMap) {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(content_type) = content_type {
            builder = builder.header("Content-Type", content_type);
        }
        let mut request = builder.body(RequestBody::from(body.to_string())).unwrap();
        match service.try_handle(&mut request) {
            Ok(response) => (response.status(), response.headers().clone()),
            Err(error) => (error.status(), error.headers().clone()),
        }
    }

    async fn writing_service(
        writer: impl GraphStoreWrite,
    ) -> anyhow::Result<(tempfile::TempDir, SparqlService)> {
        let (tmp_dir, store) = setup_test_store().await?;
        let service = SparqlService::new(HdtDirectory::with_store(store, tmp_dir.path()))
            .with_graph_store(writer);
        Ok((tmp_dir, service))
    }

    /// PUT, POST and DELETE reach the writer with the graph and its parsed
    /// triples, and get the status for what the writer did.
    #[tokio::test]
    async fn test_store_writes_reach_the_writer() -> anyhow::Result<()> {
        let recorder = Recorder::default();
        let (_tmp_dir, service) = writing_service(recorder.clone()).await?;
        let uri = "http://localhost/store?graph=http%3A%2F%2Fexample.org%2Fg";
        let triple = "<http://example.org/s> <http://example.org/p> <http://example.org/o>";
        let nt = Some("application/n-triples");
        let put = |body: &str| answer(&service, Method::PUT, uri, nt, body).0;
        assert_eq!(put(&format!("{triple} .")), StatusCode::CREATED);
        assert_eq!(put(""), StatusCode::NO_CONTENT);
        // Relative IRIs resolve against the graph's IRI.
        let post = answer(
            &service,
            Method::POST,
            uri,
            Some("text/turtle"),
            "<s> <p> <o> .",
        );
        assert_eq!(post.0, StatusCode::NO_CONTENT);
        assert_eq!(
            answer(&service, Method::DELETE, uri, None, "").0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            answer(&service, Method::DELETE, uri, None, "").0,
            StatusCode::NOT_FOUND
        );

        let graph = StoreGraph::Named(oxrdf::NamedNode::new("http://example.org/g")?);
        assert_eq!(
            recorder.calls(),
            vec![
                ("replace", graph.clone(), vec![triple.to_string()]),
                ("replace", graph.clone(), vec![]),
                ("merge", graph.clone(), vec![triple.to_string()]),
                ("delete", graph.clone(), vec![]),
                ("delete", graph, vec![]),
            ]
        );
        Ok(())
    }

    /// A POST to /store creates a graph under /store/, and answers with its
    /// IRI. ?default reaches the writer as the default graph.
    #[tokio::test]
    async fn test_store_post_creates_a_graph_and_default_is_passed_on() -> anyhow::Result<()> {
        let recorder = Recorder::default();
        let (_tmp_dir, service) = writing_service(recorder.clone()).await?;
        let body = "<http://example.org/s> <http://example.org/p> <http://example.org/o> .";
        let nt = Some("application/n-triples");
        let (status, headers) = answer(&service, Method::POST, "http://localhost/store", nt, body);
        assert_eq!(status, StatusCode::CREATED);
        let location = headers.get("location").unwrap().to_str()?.to_string();
        assert!(
            location.starts_with("http://localhost/store/"),
            "{location}"
        );
        let (status, _) = answer(
            &service,
            Method::PUT,
            "http://localhost/store?default",
            nt,
            body,
        );
        assert_eq!(status, StatusCode::CREATED);

        let calls = recorder.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "merge");
        assert_eq!(
            calls[0].1,
            StoreGraph::Named(oxrdf::NamedNode::new(location)?)
        );
        assert_eq!(calls[1].0, "replace");
        assert_eq!(calls[1].1, StoreGraph::Default);
        Ok(())
    }

    /// Requests the service turns away never reach the writer: no
    /// Content-Type, one that isn't RDF, the whole store, and methods the
    /// protocol doesn't have.
    #[tokio::test]
    async fn test_store_turns_away_bad_writes() -> anyhow::Result<()> {
        let recorder = Recorder::default();
        let (_tmp_dir, service) = writing_service(recorder.clone()).await?;
        let graph = "http://localhost/store?graph=http%3A%2F%2Fexample.org%2Fg";
        let body = "<http://example.org/s> <http://example.org/p> <http://example.org/o> .";
        let nt = Some("application/n-triples");
        assert_eq!(
            answer(&service, Method::PUT, graph, None, body).0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            answer(&service, Method::PUT, graph, Some("application/pdf"), body).0,
            StatusCode::UNSUPPORTED_MEDIA_TYPE
        );
        assert_eq!(
            answer(&service, Method::PUT, "http://localhost/store", nt, body).0,
            StatusCode::NOT_IMPLEMENTED
        );
        assert_eq!(
            answer(&service, Method::DELETE, "http://localhost/store", None, "").0,
            StatusCode::NOT_IMPLEMENTED
        );
        let (status, headers) = answer(&service, Method::PATCH, graph, nt, body);
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            headers.get("allow").unwrap(),
            "GET, HEAD, PUT, POST, DELETE"
        );
        assert_eq!(recorder.calls(), Vec::<Call>::new());
        Ok(())
    }

    /// A body that isn't valid RDF is a 400, even from a writer that skips
    /// the error.
    #[tokio::test]
    async fn test_store_invalid_body_is_400_whatever_the_writer_does() -> anyhow::Result<()> {
        struct Careless;
        impl GraphStoreWrite for Careless {
            fn replace(
                &self,
                _graph: &StoreGraph,
                triples: &mut Triples<'_>,
            ) -> Result<Written, HttpError> {
                let _ = triples.flatten().count();
                Ok(Written::Created)
            }
            fn merge(
                &self,
                graph: &StoreGraph,
                triples: &mut Triples<'_>,
            ) -> Result<Written, HttpError> {
                self.replace(graph, triples)
            }
            fn delete(&self, _graph: &StoreGraph) -> Result<bool, HttpError> {
                Ok(true)
            }
        }
        let (_tmp_dir, service) = writing_service(Careless).await?;
        let graph = "http://localhost/store?graph=http%3A%2F%2Fexample.org%2Fg";
        for method in [Method::PUT, Method::POST] {
            let (status, _) = answer(
                &service,
                method.clone(),
                graph,
                Some("text/turtle"),
                "@prefix foo",
            );
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method}");
        }
        Ok(())
    }

    /// An executor that records the updates it's given, and answers with
    /// `answer`.
    #[derive(Clone)]
    struct UpdateRecorder {
        updates: std::sync::Arc<std::sync::Mutex<Vec<spargebra::Update>>>,
        answer: Result<(), HttpError>,
    }

    impl UpdateRecorder {
        fn answering(answer: Result<(), HttpError>) -> Self {
            Self {
                updates: std::sync::Arc::default(),
                answer,
            }
        }

        fn updates(&self) -> Vec<spargebra::Update> {
            self.updates.lock().unwrap().clone()
        }
    }

    impl UpdateExecutor for UpdateRecorder {
        fn execute(&self, update: &spargebra::Update) -> Result<(), HttpError> {
            self.updates.lock().unwrap().push(update.clone());
            self.answer.clone()
        }
    }

    async fn updating_service(
        executor: impl UpdateExecutor,
    ) -> anyhow::Result<(tempfile::TempDir, SparqlService)> {
        let (tmp_dir, store) = setup_test_store().await?;
        let service = SparqlService::new(HdtDirectory::with_store(store, tmp_dir.path()))
            .with_update(executor);
        Ok((tmp_dir, service))
    }

    /// An update sent directly or in a form reaches the executor parsed,
    /// with relative IRIs resolved against the request's URL, and gets 204.
    #[tokio::test]
    async fn test_update_reaches_the_executor() -> anyhow::Result<()> {
        use spargebra::{GraphUpdateOperation, algebra::GraphTarget};

        let recorder = UpdateRecorder::answering(Ok(()));
        let (_tmp_dir, service) = updating_service(recorder.clone()).await?;
        let direct = answer(
            &service,
            Method::POST,
            "http://localhost/update",
            Some("application/sparql-update"),
            "INSERT DATA { GRAPH <g> { <s> <p> <o> } }",
        );
        assert_eq!(direct.0, StatusCode::NO_CONTENT);
        let form = answer(
            &service,
            Method::POST,
            "http://localhost/update",
            Some("application/x-www-form-urlencoded"),
            "update=DROP%20GRAPH%20%3Chttp%3A%2F%2Fexample.org%2Fg%3E",
        );
        assert_eq!(form.0, StatusCode::NO_CONTENT);
        let updates = recorder.updates();
        assert_eq!(updates.len(), 2);
        let GraphUpdateOperation::InsertData { data } = &updates[0].operations[0] else {
            panic!("expected INSERT DATA, got {}", updates[0]);
        };
        let localhost = |path: &str| oxrdf::NamedNode::new(format!("http://localhost/{path}"));
        assert_eq!(
            data[0].graph_name,
            spargebra::term::GraphName::NamedNode(localhost("g")?)
        );
        assert_eq!(data[0].subject, localhost("s")?.into());
        let GraphUpdateOperation::Drop { graph, silent } = &updates[1].operations[0] else {
            panic!("expected DROP, got {}", updates[1]);
        };
        assert_eq!(
            *graph,
            GraphTarget::NamedNode(oxrdf::NamedNode::new("http://example.org/g")?)
        );
        assert!(!silent);
        Ok(())
    }

    /// The protocol's using-graph-uri and using-named-graph-uri become the
    /// dataset of each DELETE/INSERT, and can't be given with an update that
    /// has a dataset of its own.
    #[tokio::test]
    async fn test_update_protocol_dataset() -> anyhow::Result<()> {
        use spargebra::{GraphUpdateOperation, algebra::QueryDataset};

        let recorder = UpdateRecorder::answering(Ok(()));
        let (_tmp_dir, service) = updating_service(recorder.clone()).await?;
        let uri = "http://localhost/update?using-graph-uri=http%3A%2F%2Fexample.org%2Fa&using-named-graph-uri=http%3A%2F%2Fexample.org%2Fb";
        let update = "INSERT { GRAPH <http://example.org/c> { ?s ?p ?o } } WHERE { ?s ?p ?o }";
        let (status, _) = answer(
            &service,
            Method::POST,
            uri,
            Some("application/sparql-update"),
            update,
        );
        assert_eq!(status, StatusCode::NO_CONTENT);
        let updates = recorder.updates();
        let GraphUpdateOperation::DeleteInsert { using, .. } = &updates[0].operations[0] else {
            panic!("expected a DELETE/INSERT, got {:?}", updates[0]);
        };
        assert_eq!(
            *using,
            Some(QueryDataset {
                default: vec![oxrdf::NamedNode::new("http://example.org/a")?],
                named: Some(vec![oxrdf::NamedNode::new("http://example.org/b")?]),
            })
        );

        for own in [
            "WITH <http://example.org/c> INSERT { ?s ?p ?o } WHERE { ?s ?p ?o }",
            "INSERT { GRAPH <http://example.org/c> { ?s ?p ?o } } USING <http://example.org/a> WHERE { ?s ?p ?o }",
        ] {
            let (status, _) = answer(
                &service,
                Method::POST,
                uri,
                Some("application/sparql-update"),
                own,
            );
            assert_eq!(status, StatusCode::BAD_REQUEST, "{own}");
        }
        assert_eq!(recorder.updates().len(), 1);
        Ok(())
    }

    /// Requests the service turns away never reach the executor.
    #[tokio::test]
    async fn test_update_turns_away_bad_requests() -> anyhow::Result<()> {
        let recorder = UpdateRecorder::answering(Ok(()));
        let (_tmp_dir, service) = updating_service(recorder.clone()).await?;
        let update = "http://localhost/update";
        let form = Some("application/x-www-form-urlencoded");
        for (method, uri, content_type, body, status) in [
            (Method::POST, update, form, "", StatusCode::BAD_REQUEST),
            (
                Method::POST,
                update,
                form,
                "update=CLEAR%20ALL&update=CLEAR%20ALL",
                StatusCode::BAD_REQUEST,
            ),
            (
                Method::POST,
                update,
                form,
                "update=CLEAR%20XYZ",
                StatusCode::BAD_REQUEST,
            ),
            (
                Method::POST,
                update,
                None,
                "update=CLEAR%20ALL",
                StatusCode::BAD_REQUEST,
            ),
            (
                Method::POST,
                update,
                Some("text/plain"),
                "CLEAR ALL",
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
            (
                Method::GET,
                "http://localhost/update?update=CLEAR%20ALL",
                None,
                "",
                StatusCode::BAD_REQUEST,
            ),
            (
                Method::PUT,
                update,
                form,
                "update=CLEAR%20ALL",
                StatusCode::METHOD_NOT_ALLOWED,
            ),
        ] {
            let (answered, headers) = answer(&service, method.clone(), uri, content_type, body);
            assert_eq!(answered, status, "{method} {uri} {body}");
            if status == StatusCode::METHOD_NOT_ALLOWED {
                assert_eq!(headers.get("allow").unwrap(), "GET, POST");
            }
        }
        assert_eq!(recorder.updates().len(), 0);
        Ok(())
    }

    /// The executor's error is the answer, and GET describes the service.
    #[tokio::test]
    async fn test_update_executor_error_and_description() -> anyhow::Result<()> {
        let recorder = UpdateRecorder::answering(Err(HttpError::new(
            StatusCode::NOT_IMPLEMENTED,
            "CLEAR ALL is not supported",
        )));
        let (_tmp_dir, service) = updating_service(recorder).await?;
        let (status, _) = answer(
            &service,
            Method::POST,
            "http://localhost/update",
            Some("application/sparql-update"),
            "CLEAR ALL",
        );
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED);

        let mut request = Request::get("http://localhost/update")
            .header("Accept", "application/n-triples")
            .body(RequestBody::empty())?;
        let body = read_body(handle_response(service.try_handle(&mut request))?)?;
        assert!(
            body.contains("<http://www.w3.org/ns/sparql-service-description#SPARQL11Update>"),
            "{body}"
        );
        Ok(())
    }

    /// Without a union default graph and with no graphs named, the default
    /// graph is empty and every graph is a named graph.
    #[tokio::test]
    async fn test_default_graph_without_union_is_empty() -> anyhow::Result<()> {
        use de::serve::ServiceOptions;

        let (tmp_dir, store) = setup_test_store().await?;
        let mut options = ServiceOptions::default();
        options.union_default_graph = false;
        let service = SparqlService::new(HdtDirectory::with_store(store, tmp_dir.path()))
            .with_options(options);
        let ask = |query: &str| -> anyhow::Result<bool> {
            let query: String = url::form_urlencoded::byte_serialize(query.as_bytes()).collect();
            let mut request = Request::get(format!("http://localhost/query?query={query}"))
                .header("Accept", "application/sparql-results+json")
                .body(RequestBody::empty())?;
            parse_boolean_json_result(&read_body(handle_response(
                service.try_handle(&mut request),
            )?)?)
        };
        assert!(!ask("ASK { ?s ?p ?o }")?);
        assert!(ask("ASK { GRAPH ?g { ?s ?p ?o } }")?);
        Ok(())
    }
}
